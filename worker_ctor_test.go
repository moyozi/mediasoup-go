// NewWorker reports subprocess startup failures by returning nil (mirroring the
// Node.js Worker, which emits '@failure' instead of throwing), while NewWorkerE
// reports the same failure as an error. Without the error variant a caller that
// does not check for nil gets a nil interface and panics on its first method
// call, with no clue about why the worker did not start.
package mediasoup

import "testing"

// forceWorkerStartupFailure makes NewWorker() fail regardless of whether the
// environment running the test suite already points MEDIASOUP_WORKER_BIN at a
// valid worker binary (as the e2e run does).
func forceWorkerStartupFailure(t *testing.T) {
	t.Helper()
	t.Setenv("MEDIASOUP_WORKER_BIN", "/nonexistent/mediasoup-worker")
}

func TestNewWorkerEReturnsError(t *testing.T) {
	forceWorkerStartupFailure(t)

	w, err := NewWorkerE(&WorkerSettings{})
	t.Logf("NewWorkerE() = %v, err = %v", w, err)
	if w != nil {
		t.Fatal("want nil worker on failure")
	}
	if err == nil {
		t.Fatal("want a non-nil error explaining the startup failure")
	}
}

func TestNewWorkerStillReturnsNil(t *testing.T) {
	forceWorkerStartupFailure(t)

	if w := NewWorker(&WorkerSettings{}); w != nil {
		t.Fatalf("NewWorker() = %v, want nil", w)
	}
}

func TestNewWorkerNilSettingsDoesNotPanic(t *testing.T) {
	forceWorkerStartupFailure(t)

	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("NewWorker(nil) panicked: %v", r)
		}
	}()
	_, _ = NewWorkerE(nil)
}
