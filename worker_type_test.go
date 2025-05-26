package mediasoupgo

import "testing"

// TestDefaultLogTags verifies that DefaultLogTags() returns every log tag the
// worker knows about, with no duplicate and no empty entry: the list is passed
// as --logTag arguments to the worker binary, so a bogus entry would make it
// fail to start.
func TestDefaultLogTags(t *testing.T) {
	tags := DefaultLogTags()

	if len(tags) == 0 {
		t.Fatal("DefaultLogTags() = no tag, want the full list")
	}

	seen := make(map[WorkerLogTag]struct{}, len(tags))

	for _, tag := range tags {
		if tag == "" {
			t.Error("DefaultLogTags() contains an empty tag")

			continue
		}

		if _, ok := seen[tag]; ok {
			t.Errorf("DefaultLogTags() contains %q twice", tag)

			continue
		}

		seen[tag] = struct{}{}
	}

	// Every tag the worker documents must be in there.
	for _, tag := range []WorkerLogTag{
		Info, Ice, Dtls, Rtp, Srtp, Rtcp, Rtx, Bwe, Score, Simulcast, Svc, Sctp, Message,
	} {
		if _, ok := seen[tag]; !ok {
			t.Errorf("DefaultLogTags() is missing %q", tag)
		}
	}
}
