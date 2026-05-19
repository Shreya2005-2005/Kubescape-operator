package watcher

import (
	"context"

	"github.com/kubescape/go-logger"
	"github.com/kubescape/go-logger/helpers"
	"github.com/kubescape/k8s-interface/k8sinterface"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/dynamic"
)

// SecurityException CRD GVRs
var (
	securityExceptionGVR = schema.GroupVersionResource{
		Group:   "kubescape.io",
		Version: "v1beta1",
		Resource: "securityexceptions",
	}
	clusterSecurityExceptionGVR = schema.GroupVersionResource{
		Group:   "kubescape.io",
		Version: "v1beta1",
		Resource: "clustersecurityexceptions",
	}
)

// SecurityExceptionWatchHandler watches SecurityException and
// ClusterSecurityException CRDs. On any change (add/update/delete)
// it enqueues a debounced rescan via CooldownQueue.
//
// This enables GitOps-native workflows: a Git commit that changes
// a SecurityException resource automatically triggers a fresh
// kubescape posture scan within the cooldown window.
type SecurityExceptionWatchHandler struct {
	k8sAPI        *k8sinterface.KubernetesApi
	dynamicClient dynamic.Interface
	eventQueue    *CooldownQueue
}

// NewSecurityExceptionWatchHandler creates a new watcher.
func NewSecurityExceptionWatchHandler(
	k8sAPI *k8sinterface.KubernetesApi,
	eventQueue *CooldownQueue,
) *SecurityExceptionWatchHandler {
	return &SecurityExceptionWatchHandler{
		k8sAPI:        k8sAPI,
		dynamicClient: k8sAPI.DynamicClient,
		eventQueue:    eventQueue,
	}
}

// Watch starts watching both SecurityException (namespaced) and
// ClusterSecurityException (cluster-scoped) resources.
// Blocks until ctx is cancelled.
func (h *SecurityExceptionWatchHandler) Watch(ctx context.Context) {
	logger.L().Ctx(ctx).Info("SecurityExceptionWatchHandler: starting watchers")

	// watch namespaced SecurityExceptions in all namespaces
	go h.watchResource(ctx, securityExceptionGVR, "")

	// watch cluster-scoped ClusterSecurityExceptions
	go h.watchResource(ctx, clusterSecurityExceptionGVR, "cluster")

	<-ctx.Done()
	logger.L().Ctx(ctx).Info("SecurityExceptionWatchHandler: context cancelled, stopping")
}

// watchResource watches a single GVR and enqueues events to CooldownQueue.
// It restarts automatically on watch errors (retried by watchretry pattern).
func (h *SecurityExceptionWatchHandler) watchResource(
	ctx context.Context,
	gvr schema.GroupVersionResource,
	scope string,
) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		watcher, err := h.startWatch(ctx, gvr)
		if err != nil {
			logger.L().Ctx(ctx).Warning("SecurityExceptionWatchHandler: watch start failed, retrying",
				helpers.String("resource", gvr.Resource),
				helpers.Error(err))
			continue
		}

		logger.L().Ctx(ctx).Info("SecurityExceptionWatchHandler: watching",
			helpers.String("resource", gvr.Resource),
			helpers.String("scope", scope))

		h.processEvents(ctx, watcher, gvr)
	}
}

// startWatch initialises a watch on the given GVR.
func (h *SecurityExceptionWatchHandler) startWatch(
	ctx context.Context,
	gvr schema.GroupVersionResource,
) (watch.Interface, error) {
	return h.dynamicClient.Resource(gvr).
		Namespace("").
		Watch(ctx, metav1.ListOptions{})
}

// processEvents drains the watcher channel and enqueues each event
// into the CooldownQueue. Returns when the channel closes or ctx is done.
func (h *SecurityExceptionWatchHandler) processEvents(
	ctx context.Context,
	w watch.Interface,
	gvr schema.GroupVersionResource,
) {
	defer w.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case event, ok := <-w.ResultChan():
			if !ok {
				logger.L().Ctx(ctx).Warning("SecurityExceptionWatchHandler: watch channel closed",
					helpers.String("resource", gvr.Resource))
				return
			}
			h.handleEvent(ctx, event, gvr)
		}
	}
}

// handleEvent logs the event type and enqueues it to CooldownQueue
// which debounces rapid successive changes before triggering rescan.
func (h *SecurityExceptionWatchHandler) handleEvent(
	ctx context.Context,
	event watch.Event,
	gvr schema.GroupVersionResource,
) {
	switch event.Type {
	case watch.Added, watch.Modified, watch.Deleted:
		logger.L().Ctx(ctx).Info("SecurityExceptionWatchHandler: exception changed, queuing rescan",
			helpers.String("resource", gvr.Resource),
			helpers.String("eventType", string(event.Type)))

		// Enqueue to CooldownQueue — debounces rapid successive changes
		// (e.g. GitOps applying multiple exceptions at once)
		h.eventQueue.Enqueue(event)

		// Emit Kubernetes Event for observability
		h.emitK8sEvent(ctx, event)

	default:
		// BOOKMARK, ERROR events — ignore
	}
}

// emitK8sEvent creates a Kubernetes Event on the SecurityException
// resource so users can see when exceptions triggered rescans.
func (h *SecurityExceptionWatchHandler) emitK8sEvent(
	ctx context.Context,
	event watch.Event,
) {
	obj, ok := event.Object.(metav1.Object)
	if !ok {
		return
	}

	namespace := obj.GetNamespace()
	if namespace == "" {
		namespace = "kubescape" // cluster-scoped resources use operator namespace
	}

	k8sEvent := &corev1.Event{
		ObjectMeta: metav1.ObjectMeta{
			GenerateName: "security-exception-",
			Namespace:    namespace,
		},
		InvolvedObject: corev1.ObjectReference{
			Name:      obj.GetName(),
			Namespace: namespace,
		},
		Reason:  "SecurityExceptionChanged",
		Message: "SecurityException resource changed — posture rescan queued",
		Type:    corev1.EventTypeNormal,
	}

	_, err := h.k8sAPI.KubernetesClient.CoreV1().
		Events(namespace).
		Create(ctx, k8sEvent, metav1.CreateOptions{})
	if err != nil {
		logger.L().Ctx(ctx).Warning("SecurityExceptionWatchHandler: failed to emit event",
			helpers.String("name", obj.GetName()),
			helpers.Error(err))
	}
}
