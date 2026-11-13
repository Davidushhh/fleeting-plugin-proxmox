package instancegroup

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"gitlab.com/gitlab-org/fleeting/plugins/proxmox/internal/metrics"
	"gitlab.com/gitlab-org/fleeting/plugins/proxmox/internal/proxmoxclient"
)

const templateRefreshInterval = 5 * time.Minute

func (g *Group) prepareManagedTemplate(ctx context.Context, source proxmoxclient.ClusterResource, staged ManagedTemplate, method managedTemplateStageMethod, version string) (proxmoxclient.ClusterResource, error) {
	nodes := []string{staged.Node}
	if source.Node != staged.Node {
		nodes = append(nodes, source.Node)
	}
	g.mu.Lock()
	for _, node := range nodes {
		g.pendingStages[node]++
	}
	g.mu.Unlock()
	defer func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		for _, node := range nodes {
			g.pendingStages[node]--
			if g.pendingStages[node] == 0 {
				delete(g.pendingStages, node)
			}
		}
	}()
	err := g.cloneLimiter.Do(ctx, func(ctx context.Context) error {
		return g.createManagedTemplate(ctx, source, staged, method, version)
	})
	if err != nil {
		g.cleanupFailedManagedTemplate(staged, source.Node)
		return proxmoxclient.ClusterResource{}, err
	}
	resource, err := g.waitManagedTemplateResource(ctx, staged)
	if err != nil {
		g.cleanupFailedManagedTemplate(staged, source.Node)
	}
	return resource, err
}

func (g *Group) cloneStagedVM(ctx context.Context, source proxmoxclient.ClusterResource, staged ManagedTemplate, request proxmoxclient.CloneRequest) (string, error) {
	// Initial staging precedes control registration. Live staging follows the same
	// submission gate as runner clones; pendingStages keeps drain EMPTY false until
	// the full operation (including rollback) finishes, without blocking other nodes.
	g.templateMu.RLock()
	live := g.templatesByNode != nil
	g.templateMu.RUnlock()
	if live {
		release, err := g.placement.BeginClone(staged.Node)
		if err != nil {
			return "", err
		}
		defer release()
	}
	return g.client.CloneVM(ctx, source.Node, source.VMID, request)
}

func (g *Group) startTemplateRefresh() {
	g.templateWg.Add(1)
	go func() {
		defer g.templateWg.Done()
		ticker := time.NewTicker(templateRefreshInterval)
		defer ticker.Stop()
		g.runTemplateRefresh(ticker.C)
	}()
}

func (g *Group) runTemplateRefresh(ticks <-chan time.Time) {
	for {
		select {
		case <-g.runCtx.Done():
			return
		case <-ticks:
			// Staging may involve several nodes, each with its own clone timeout.
			err := g.refreshTemplates(g.runCtx)
			if g.runCtx.Err() != nil {
				return
			}
			if errors.Is(err, metrics.ErrPlacementPaused) {
				g.log.Debug("template refresh deferred while placement is paused", "phase", "template-stage")
				continue
			}
			event := metrics.ProblemEvent{Code: "template_refresh_failed", Phase: "template-stage", Severity: "error", State: metrics.ProblemResolved}
			if err != nil {
				event.State = metrics.ProblemActive
				event.Message = err.Error()
				g.log.Error("template refresh failed; keeping available templates", "phase", "template-stage", "error", err)
			}
			g.reportProblem(event)
		}
	}
}

func (g *Group) refreshTemplates(ctx context.Context) error {
	topology, err := g.prepareTemplateTopology(ctx)
	if err != nil {
		return err
	}
	if err := g.activateTemplateTopology(ctx, topology, "template-stage"); err != nil {
		return err
	}
	return g.cleanupRetiredTemplates(ctx, nil)
}

type templateTopology struct {
	resources      []proxmoxclient.ClusterResource
	templates      map[string]templateChoice
	sizing         proxmoxclient.ClusterResource
	disk           string
	storageNodes   map[string]map[string]struct{}
	storageShared  map[string]bool
	storagePlugins map[string]string
}

func (g *Group) prepareTemplateTopology(ctx context.Context) (templateTopology, error) {
	resources, err := g.client.ListClusterResources(ctx, "vm")
	if err != nil {
		return templateTopology{}, err
	}
	templates, err := g.findTemplates(resources)
	if err != nil {
		return templateTopology{}, err
	}
	g.templateMu.RLock()
	live := g.templatesByNode != nil
	g.templateMu.RUnlock()
	if live {
		versions := make(map[int]string, len(templates))
		for _, template := range templates {
			config, err := g.client.GetVMConfig(ctx, template.Node, template.VMID)
			if err != nil {
				return templateTopology{}, err
			}
			versions[template.VMID] = descriptionValue(config.Description, sourceTemplateVersionKey)
		}
		// Keep the active generation and completed parts of the desired generation.
		if err := g.cleanupRetiredTemplates(ctx, versions); err != nil {
			g.log.Warn("retired template cleanup failed", "phase", "template-stage", "error", err)
		}
	}
	storages, err := g.client.ListClusterResources(ctx, "storage")
	if err != nil {
		return templateTopology{}, err
	}
	shared := indexSharedStorages(storages)
	nodes, err := g.loadTemplateStorageNodes(ctx, templates, storages)
	if err != nil {
		return templateTopology{}, err
	}
	if g.cfg.TemplateStageMode != "off" {
		if live {
			// Initial staging precedes control registration; live staging must
			// wait for initial synchronization and respect maintenance drains.
			for _, node := range g.cfg.Nodes {
				if err := g.placement.Check(node); err != nil {
					return templateTopology{}, err
				}
			}
		}
		templates, err = g.stageTemplates(ctx, templates, nodes, shared)
		if err != nil {
			return templateTopology{}, err
		}
		nodes, err = g.loadTemplateStorageNodes(ctx, templates, storages)
		if err != nil {
			return templateTopology{}, err
		}
	}
	choices, sizing, disk, err := g.resolveNodeTemplates(ctx, templates, nodes, shared)
	if err != nil {
		return templateTopology{}, err
	}
	return templateTopology{
		resources:      resources,
		templates:      choices,
		sizing:         sizing,
		disk:           disk,
		storageNodes:   indexStorageNodes(storages),
		storageShared:  shared,
		storagePlugins: indexStoragePlugins(storages),
	}, nil
}

func (g *Group) activateTemplateTopology(ctx context.Context, topology templateTopology, phase string) error {
	// Publication is atomic with planning; plans retain their original source and
	// disk device until provisioning finishes. Preparation never holds this lock.
	g.templateMu.Lock()
	defer g.templateMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	initial := g.templatesByNode == nil
	changed := topology.disk != g.templateDisk ||
		topology.sizing.MaxMem != g.templateSizing.MaxMem ||
		topology.sizing.MaxCPU != g.templateSizing.MaxCPU ||
		topology.sizing.MaxDisk != g.templateSizing.MaxDisk ||
		len(topology.templates) != len(g.templatesByNode)
	for node, choice := range topology.templates {
		old := g.templatesByNode[node]
		changed = changed || old.Resource.VMID != choice.Resource.VMID || old.Resource.Node != choice.Resource.Node
	}
	g.templatesByNode = topology.templates
	g.templateSizing, g.templateDisk = topology.sizing, topology.disk
	g.storageNodes, g.storageShared, g.storagePlugins = topology.storageNodes, topology.storageShared, topology.storagePlugins
	if initial || changed {
		if !initial {
			g.log.Info("new template generation activated", "phase", phase)
		}
		g.logEffectiveTopology(phase)
	}
	return nil
}

func (g *Group) cleanupRetiredTemplates(ctx context.Context, preparing map[int]string) error {
	if g.cfg.TemplateStageMode == "off" || g.cfg.TemplateVMIDMin == 0 {
		return nil
	}
	if g.cfg.ShutdownTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, g.cfg.ShutdownTimeout)
		defer cancel()
	}
	// The single refresh worker serializes activation with cleanup. Publication
	// waits for planning readers to register their references before retiring a source.
	g.templateMu.RLock()
	active := make(map[int]bool)
	for _, choice := range g.templatesByNode {
		active[choice.Resource.VMID] = true
	}
	g.templateMu.RUnlock()
	resources, err := g.client.ListClusterResources(ctx, "vm")
	if err != nil {
		return err
	}
	for _, artifact := range g.findManagedTemplateArtifacts(resources) {
		if !artifact.Complete || active[artifact.VMID] {
			continue
		}
		if err := g.placement.Check(artifact.Node); err != nil {
			continue
		}
		g.mu.Lock()
		pending := g.pendingTemplates[artifact.VMID] > 0
		g.mu.Unlock()
		if pending {
			continue
		}
		if version, ok := preparing[artifact.SourceVMID]; ok {
			config, err := g.client.GetVMConfig(ctx, artifact.Node, artifact.VMID)
			if err != nil {
				return err
			}
			if shouldReuseManagedTemplate(version, descriptionValue(config.Description, stagedTemplateVersionKey)) {
				continue
			}
		}
		dependent, err := g.templateHasDependentDisks(ctx, artifact.ManagedTemplate)
		if err != nil {
			return fmt.Errorf("check retired template %s: %w", artifact.ID, err)
		}
		if dependent {
			continue
		}
		g.log.Info("deleting retired template generation", "phase", "template-stage", "template", artifact.ID)
		if err := g.destroyManagedTemplate(ctx, artifact.ManagedTemplate, false); err != nil {
			return fmt.Errorf("delete retired template %s: %w", artifact.ID, err)
		}
	}
	return nil
}

func (g *Group) templateHasDependentDisks(ctx context.Context, template ManagedTemplate) (bool, error) {
	config, err := g.client.GetVMConfig(ctx, template.Node, template.VMID)
	if err != nil {
		return false, err
	}
	storages := make(map[string]bool)
	for _, device := range config.DiskDeviceNames() {
		value := config.DiskValue(device)
		if !isResizableDiskValue(value) {
			continue
		}
		storage, err := extractStorageName(value)
		if err != nil {
			return false, err
		}
		storages[storage] = true
	}
	if len(storages) == 0 {
		return true, nil // No reliable disk inventory: retain the template.
	}
	for storage := range storages {
		volumes, err := g.client.ListStorageVolumes(ctx, template.Node, storage)
		if err != nil {
			return false, err
		}
		bases := make(map[string]bool)
		for _, volume := range volumes {
			if volume.VMID == template.VMID {
				bases[volume.VolID] = true
				bases[strings.TrimPrefix(volume.VolID, storage+":")] = true
			}
		}
		if len(bases) == 0 {
			return true, nil
		}
		for _, volume := range volumes {
			if volume.Parent != "" && bases[volume.Parent] {
				return true, nil
			}
		}
	}
	return false, nil
}
