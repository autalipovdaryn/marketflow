package http

import (
	"context"
	"net/http"
	"time"
)

type Server struct {
	srv     http.Server
	handler *Handler

	wsHandler http.Handler
}

func NewServer(wsHandler http.Handler, handler *Handler, addr string) *Server {
	s := &Server{
		srv: http.Server{
			Addr: addr,
		},
		handler:   handler,
		wsHandler: wsHandler,
	}

	s.srv.Handler = s.router()

	return s
}

func (s *Server) Start() error {
	if err := s.srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		return err
	}

	return nil
}

func (s *Server) Shutdown() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	return s.srv.Shutdown(ctx)
}

func (s *Server) router() *http.ServeMux {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /api/v1/prices/{exchange}/{pair}", s.handler.GetPrice)
	mux.HandleFunc("GET /api/v1/prices/{exchange}/{pair}/stats", s.handler.getPriceStats)
	mux.HandleFunc("GET /api/v1/prices/{exchange}/{pair}/history", s.handler.GetPriceHistory)
	mux.Handle("GET /api/v1/ws", s.wsHandler)

	return mux
}
