/*
Copyright The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package main

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	resourceapi "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/dynamic-resource-allocation/resourceslice"
)

// deviceHealthEvents only logs a publishResources error after a taint update.
// That relies on the ResourceSlice controller behind the kubeletplugin helper:
// after the first publish, PublishResources only hands the new resources to
// the controller, which writes them asynchronously and retries failed writes
// with rate-limited backoff. This test pins that behavior: a taint added while
// the API server rejects writes still reaches the ResourceSlice.
func TestResourceSliceTaintPublishedAfterAPIFailures(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	client := k8sfake.NewSimpleClientset()
	var failNext, failed atomic.Int32
	client.PrependReactor("*", "resourceslices", func(action k8stesting.Action) (bool, runtime.Object, error) {
		switch action.GetVerb() {
		case "create", "update", "patch":
			if failNext.Load() > 0 {
				failNext.Add(-1)
				failed.Add(1)
				return true, nil, errors.New("injected API server failure")
			}
		}
		return false, nil, nil
	})

	const nodeName = "node-1"
	resources := func(taints []resourceapi.DeviceTaint) *resourceslice.DriverResources {
		return &resourceslice.DriverResources{Pools: map[string]resourceslice.Pool{
			nodeName: {Slices: []resourceslice.Slice{{Devices: []resourceapi.Device{{Name: "gpu-0", Taints: taints}}}}},
		}}
	}
	var reported atomic.Int32
	controller, err := resourceslice.StartController(ctx, resourceslice.Options{
		DriverName: DriverName,
		KubeClient: client,
		Owner:      &resourceslice.Owner{APIVersion: "v1", Kind: "Node", Name: nodeName, UID: "node-1-uid"},
		Resources:  resources(nil),
		ErrorHandler: func(_ context.Context, err error, msg string) {
			reported.Add(1)
			t.Logf("ResourceSlice controller error: %s: %v", msg, err)
		},
	})
	require.NoError(t, err)
	defer controller.Stop()

	gpu0Tainted := func() (bool, error) {
		slices, err := client.ResourceV1().ResourceSlices().List(ctx, metav1.ListOptions{})
		if err != nil {
			return false, err
		}
		for _, slice := range slices.Items {
			for _, device := range slice.Spec.Devices {
				if device.Name == "gpu-0" && len(device.Taints) > 0 {
					return true, nil
				}
			}
		}
		return false, nil
	}

	require.Eventually(t, func() bool {
		slices, err := client.ResourceV1().ResourceSlices().List(ctx, metav1.ListOptions{})
		return err == nil && len(slices.Items) == 1
	}, 10*time.Second, 10*time.Millisecond, "initial ResourceSlice was not published")

	// A health event taints the device while the next three writes fail.
	failNext.Store(3)
	controller.Update(resources([]resourceapi.DeviceTaint{{
		Key:    TaintKeyXID,
		Value:  "79",
		Effect: resourceapi.DeviceTaintEffectNoSchedule,
	}}))

	require.Eventually(t, func() bool {
		tainted, err := gpu0Tainted()
		return err == nil && tainted
	}, 10*time.Second, 10*time.Millisecond, "taint was not published after the API server recovered")
	require.Equal(t, int32(3), failed.Load(), "all injected write failures should be hit")
	require.Equal(t, int32(3), reported.Load(), "each failed write should be reported to the error handler")
}
