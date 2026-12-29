package server

import (
	"errors"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/manager"
	"github.com/sirrobot01/decypharr/pkg/usenet"
)

// Old imports with RAR volumes in the wrong order (pkg/manager/volumeorder.go).

func volumeOrderReply(w http.ResponseWriter, body any, code int, err error) {
	switch {
	case err == nil:
	case errors.Is(err, usenet.ErrNZBNotFound):
		code = http.StatusNotFound
	case errors.Is(err, manager.ErrVolumeBusy), errors.Is(err, manager.ErrVolumeNotFixed),
		errors.Is(err, manager.ErrVolumeNoUsenet), errors.Is(err, usenet.ErrVolumeChanged):
		code = http.StatusConflict
	default:
		code = http.StatusInternalServerError
	}
	if err != nil {
		body = map[string]string{"error": err.Error()}
	}
	utils.JSONResponse(w, body, code)
}

// handleVolumeOrder: ?estimate=1 also works out how much a check would download.
func (s *Server) handleVolumeOrder(w http.ResponseWriter, r *http.Request) {
	st, err := s.manager.VolumeCheckStatus(r.URL.Query().Get("estimate") == "1")
	if errors.Is(err, manager.ErrVolumeNoUsenet) {
		st, err = manager.VolumeStatus{}, nil // nothing to check
	}
	volumeOrderReply(w, st, http.StatusOK, err)
}

func (s *Server) handleVolumeOrderRun(w http.ResponseWriter, r *http.Request) {
	run, err := s.manager.StartVolumeCheck(r.URL.Query().Get("again") == "1")
	volumeOrderReply(w, run, http.StatusAccepted, err)
}

func (s *Server) handleVolumeOrderStop(w http.ResponseWriter, _ *http.Request) {
	volumeOrderReply(w, map[string]bool{"stopped": s.manager.StopVolumeCheck()}, http.StatusOK, nil)
}

func (s *Server) handleVolumeOrderAction(w http.ResponseWriter, r *http.Request) {
	act, ok := map[string]func(string) error{"fix": s.manager.FixVolumes, "undo": s.manager.UndoVolumes,
		"replace": s.manager.ReplaceVolumes}[chi.URLParam(r, "action")]
	if !ok {
		utils.JSONResponse(w, map[string]string{"error": "unknown action"}, http.StatusNotFound)
		return
	}
	volumeOrderReply(w, map[string]bool{"ok": true}, http.StatusOK, act(chi.URLParam(r, "id")))
}
