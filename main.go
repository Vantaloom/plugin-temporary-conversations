// Binary `vantaloom-plugin-temporary-conversations` (`builtin.temporary-conversations`, L65): keeps how long a temporary
// conversation may go without a user prompt, and deletes the ones whose clock ran out the way a person deletes one
// (acp-host closes it, conversations deletes it and its folders, then its sub-agent conversations). A conversation
// with anything still running is not deleted; the reason goes onto it and the next pass tries again. Woken at boot
// and kept awake by a lease: passes run hourly and when the next temporary conversation is due.
package main

import (
	"net/http"

	"vantaloom.dev/plugins/temporary-conversations/service"
	"vantaloom.dev/proto/gen/vantaloom/plugins/acp_host/v1/acp_hostv1connect"
	"vantaloom.dev/proto/gen/vantaloom/plugins/conversations/v1/conversationsv1connect"
	"vantaloom.dev/proto/gen/vantaloom/plugins/temporary_conversations/v1/temporary_conversationsv1connect"
	"vantaloom.dev/sdk/go/plugin"
	"vantaloom.dev/sdk/go/transport"
)

func main() {
	plugin.Run("builtin.temporary-conversations", func(env plugin.RuntimeEnv, scope *plugin.Scope, mux *http.ServeMux) error {
		svc, err := service.New(service.Options{
			DataDir:       env.DataDir,
			NodeID:        env.EffectiveNodeID(),
			Conversations: conversationsv1connect.NewConversationsServiceClient(env.CapabilityClient("conversations"), env.KernelURL, transport.DefaultConnectOptions()...),
			Sessions:      acp_hostv1connect.NewAcpHostServiceClient(env.CapabilityClient("acp-host"), env.KernelURL, transport.DefaultConnectOptions()...),
			Processes:     service.KernelProcesses(env),
		})
		if err != nil {
			return err
		}
		pub := plugin.NewTopicPublisher(env, service.SettingsTopic, svc.SettingsPayload)
		scope.OnDispose(pub.Close)
		svc.SetMarker(pub)
		pub.Mark()
		scope.OnDispose(env.AcquireLeaseContext(scope.Context(), "temporary conversations cleanup"))
		scope.Go("temporary-conversations.loop", svc.Run)

		path, h := temporary_conversationsv1connect.NewTemporaryConversationsServiceHandler(svc, transport.DefaultHandlerOptions()...)
		mux.Handle(path, h)
		return nil
	})
}
