package service

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"connectrpc.com/connect"

	kernelv1 "vantaloom.dev/proto/gen/vantaloom/kernel/v1"
	"vantaloom.dev/proto/gen/vantaloom/kernel/v1/kernelv1connect"
	resourcesv1 "vantaloom.dev/proto/gen/vantaloom/resources/v1"
	"vantaloom.dev/proto/gen/vantaloom/resources/v1/resourcesv1connect"
	"vantaloom.dev/sdk/go/plugin"
)

// What still runs for a conversation comes from the process owners (the same `resources.processes.*` the resource
// watchdog asks, L50 / L51): the terminal plugin reports interactive terminals (one group per conversation a terminal
// belongs to, L62) and the commands run for conversations; acp-host reports agent processes, which do not hold a
// conversation back (closing it stops them).

// ownerCapabilityPrefix: a plugin that runs processes for conversations provides `resources.processes.<plugin>`.
const ownerCapabilityPrefix = "resources.processes."

// askOwnerTimeout bounds one owner's answer; asking a sleeping owner starts it first.
const askOwnerTimeout = 30 * time.Second

// ProcessReport is what every owner said: the process groups, and what could not be asked or listed.
type ProcessReport struct {
	Groups   []*resourcesv1.OwnedProcessGroup
	Problems []string
}

// Processes lists what runs (the kernel's process owners in production, a fake in tests).
type Processes interface {
	Report(ctx context.Context) (ProcessReport, error)
}

type kernelProcesses struct {
	env    plugin.RuntimeEnv
	kernel kernelv1connect.KernelTransportServiceClient
}

// KernelProcesses asks every enabled process owner among the kernel's plugins, sleeping ones too (asking wakes them:
// the terminal plugin may sleep while the pty daemon's terminals run on).
func KernelProcesses(env plugin.RuntimeEnv) Processes {
	return kernelProcesses{env: env, kernel: env.KernelTransportClient()}
}

func (k kernelProcesses) Report(ctx context.Context) (ProcessReport, error) {
	res, err := k.kernel.ListPlugins(ctx, connect.NewRequest(&kernelv1.ListPluginsRequest{}))
	if err != nil {
		return ProcessReport{}, fmt.Errorf("list plugins: %w", err)
	}
	type owner struct{ capability, pluginID string }
	var owners []owner
	for _, p := range res.Msg.GetPlugins() {
		if !p.GetEnabled() || p.GetSupersededBy() != "" || p.GetRuntimeState() == kernelv1.PluginRuntimeState_PLUGIN_RUNTIME_STATE_CIRCUIT_OPEN {
			continue
		}
		for _, c := range p.GetProvides() {
			if strings.HasPrefix(c, ownerCapabilityPrefix) {
				owners = append(owners, owner{capability: c, pluginID: p.GetPluginId()})
			}
		}
	}
	sort.Slice(owners, func(i, j int) bool { return owners[i].capability < owners[j].capability })
	var out ProcessReport
	for _, o := range owners {
		client := resourcesv1connect.NewProcessOwnerServiceClient(k.env.CapabilityClient(o.capability), k.env.KernelURL)
		aCtx, cancel := context.WithTimeout(ctx, askOwnerTimeout)
		r, err := client.ListOwnedProcesses(aCtx, connect.NewRequest(&resourcesv1.ListOwnedProcessesRequest{}))
		cancel()
		if err != nil {
			out.Problems = append(out.Problems, fmt.Sprintf("%s: %v", o.pluginID, err))
			continue
		}
		out.Groups = append(out.Groups, r.Msg.GetGroups()...)
		for _, p := range r.Msg.GetProblems() {
			out.Problems = append(out.Problems, o.pluginID+": "+p)
		}
	}
	return out, nil
}
