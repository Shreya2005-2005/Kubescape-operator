package watcher

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"github.com/kubescape/k8s-interface/k8sinterface"
)

func makeTestSecurityException(name, namespace string) *unstructured.Unstructured {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   "kubescape.io",
		Version: "v1beta1",
		Kind:    "SecurityException",
	})
	obj.SetName(name)
	obj.SetNamespace(namespace)
	obj.Object["spec"] = map[string]interface{}{
		"reason": "accepted-risk",
		"posture": []interface{}{
			map[string]interface{}{
				"controlID": "C-0016",
				"action":    "ignore",
			},
		},
	}
	return obj
}

func TestCooldownQueue_EnqueueAndReceive(t *testing.T) {
	// ARRANGE
	q := NewCooldownQueueWithParams(100*time.Millisecond, 50*time.Millisecond)
	defer q.Stop()

	se := makeTestSecurityException("test-se", "default")
	event := watch.Event{
		Type:   watch.Added,
		Object: se,
	}

	// ACT
	q.Enqueue(event)

	// ASSERT — event should arrive within cooldown window
	select {
	case received := <-q.ResultChan:
		assert.Equal(t, watch.Added, received.Type)
	case <-time.After(2 * time.Second):
		t.Fatal("expected event in CooldownQueue but timed out")
	}
}

func TestCooldownQueue_Debounce(t *testing.T) {
	// ARRANGE — rapid successive events should be debounced to one
	q := NewCooldownQueueWithParams(200*time.Millisecond, 50*time.Millisecond)
	defer q.Stop()

	se := makeTestSecurityException("test-se", "default")

	// ACT — enqueue same resource 5 times rapidly
	for i := 0; i < 5; i++ {
		q.Enqueue(watch.Event{Type: watch.Modified, Object: se})
	}

	// ASSERT — only one event should come through (debounced)
	count := 0
	timeout := time.After(500 * time.Millisecond)
loop:
	for {
		select {
		case <-q.ResultChan:
			count++
		case <-timeout:
			break loop
		}
	}
	assert.Equal(t, 1, count, "CooldownQueue should debounce rapid events to 1")
}

func TestCooldownQueue_Stop(t *testing.T) {
	// ARRANGE
	q := NewCooldownQueueWithParams(100*time.Millisecond, 50*time.Millisecond)

	// ACT
	q.Stop()

	// ASSERT — Closed() should return true
	assert.True(t, q.Closed())
}

func TestSecurityExceptionWatchHandler_HandleEvent_EnqueuesRescan(t *testing.T) {
	// ARRANGE
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)

	k8sClient := k8sfake.NewSimpleClientset()
	dynamicClient := fake.NewSimpleDynamicClient(scheme)

	k8sAPI := &k8sinterface.KubernetesApi{
		KubernetesClient: k8sClient,
		DynamicClient:    dynamicClient,
	}

	q := NewCooldownQueueWithParams(100*time.Millisecond, 50*time.Millisecond)
	defer q.Stop()

	handler := NewSecurityExceptionWatchHandler(k8sAPI, q)

	se := makeTestSecurityException("nginx-exception", "default")
	event := watch.Event{Type: watch.Added, Object: se}

	// ACT
	handler.handleEvent(context.Background(), event, securityExceptionGVR)

	// ASSERT — event should be in queue
	select {
	case received := <-q.ResultChan:
		assert.Equal(t, watch.Added, received.Type)
	case <-time.After(2 * time.Second):
		t.Fatal("expected event enqueued after handleEvent")
	}
}

func TestSecurityExceptionWatchHandler_IgnoresBookmarkEvents(t *testing.T) {
	// ARRANGE
	scheme := runtime.NewScheme()
	k8sClient := k8sfake.NewSimpleClientset()
	dynamicClient := fake.NewSimpleDynamicClient(scheme)

	k8sAPI := &k8sinterface.KubernetesApi{
		KubernetesClient: k8sClient,
		DynamicClient:    dynamicClient,
	}

	q := NewCooldownQueueWithParams(100*time.Millisecond, 50*time.Millisecond)
	defer q.Stop()

	handler := NewSecurityExceptionWatchHandler(k8sAPI, q)
	se := makeTestSecurityException("test", "default")

	// ACT — send BOOKMARK event (should be ignored)
	handler.handleEvent(context.Background(),
		watch.Event{Type: watch.Bookmark, Object: se},
		securityExceptionGVR)

	// ASSERT — nothing in queue
	select {
	case <-q.ResultChan:
		t.Fatal("BOOKMARK event should not be enqueued")
	case <-time.After(300 * time.Millisecond):
		// correct — nothing received
	}
}
