package server

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/sirrobot01/decypharr/pkg/manager"
	"github.com/sirrobot01/decypharr/pkg/usenet"
)

func TestVolumeOrderReplies(t *testing.T) {
	for _, c := range []struct {
		err  error
		code int
	}{{nil, 200}, {manager.ErrVolumeBusy, 409}, {manager.ErrVolumeNotFixed, 409}, {usenet.ErrVolumeChanged, 409},
		{usenet.ErrNZBNotFound, 404}, {errors.New("disk full"), 500}} {
		w := httptest.NewRecorder()
		volumeOrderReply(w, map[string]bool{"ok": true}, 200, c.err)
		if w.Code != c.code || c.err != nil && !strings.Contains(w.Body.String(), c.err.Error()) {
			t.Errorf("%v: %d %s", c.err, w.Code, w.Body)
		}
	}
	// Without usenet there is nothing to check, which isn't an error.
	s := &Server{manager: &manager.Manager{}}
	w := httptest.NewRecorder()
	s.handleVolumeOrder(w, httptest.NewRequest(http.MethodGet, "/api/volume-order", nil))
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"migrated": 0`) {
		t.Errorf("no usenet: %d %s", w.Code, w.Body)
	}
}
