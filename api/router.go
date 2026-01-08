// api/router.go
package api

import (
	"fmt"
	"github.com/devadigapratham/raft3d/api/handlers"
	"github.com/devadigapratham/raft3d/raft"
	"github.com/gin-gonic/gin"
)

// SetupRouter sets up the API routes
func SetupRouter(node *raft.Node) *gin.Engine {
	router := gin.Default()

	// Create the handler
	handler := handlers.NewHandler(node)

	// Apply middleware
	router.Use(handler.RaftLeaderMiddleware())

	// API group
	api := router.Group("/api/v1")
	{
		// Printer endpoints
		api.POST("/printers", handler.CreatePrinter)
		api.GET("/printers", handler.GetPrinters)

		// Filament endpoints
		api.POST("/filaments", handler.CreateFilament)
		api.GET("/filaments", handler.GetFilaments)

		// Print job endpoints
		api.POST("/print_jobs", handler.CreatePrintJob)
		api.GET("/print_jobs", handler.GetPrintJobs)
		api.POST("/print_jobs/:id/status", handler.UpdatePrintJobStatus)
	}

	// Add a raft status endpoint
	router.GET("/api/v1/status", func(c *gin.Context) {
		c.JSON(200, gin.H{
			"is_leader":   node.Leader(),
			"leader_addr": node.LeaderAddress(),
			"state":       node.State().String(),
		})
	})

	// Add a debug endpoint to list all routes
	router.GET("/debug/routes", func(c *gin.Context) {
		routes := make([]string, 0)
		for _, route := range router.Routes() {
			routes = append(routes, fmt.Sprintf("%s %s", route.Method, route.Path))
		}
		c.JSON(200, routes)
	})

	return router
}
