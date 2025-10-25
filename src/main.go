package main

import (
	"log"
	"mi-proyecto/kafka"  // Cambiar: services → kafka
	"mi-proyecto/rutas"
	"os"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/joho/godotenv"
)

func main() {
	// CARGAR VARIABLES DE ENTORNO PRIMERO
	errorVariables := godotenv.Load()
	if errorVariables != nil {
		panic(errorVariables)
	}

	// Inicializar Kafka con retry
	brokers := []string{"kafka:9092"}
	if err := initializeKafkaWithRetry(brokers, 5, 10*time.Second); err != nil {
		log.Printf("Failed to initialize Kafka after retries: %v", err)
		// No panic, continue without Kafka for now
	}

	gin.SetMode(gin.ReleaseMode)
	router := gin.Default()
	router.Use(corsMiddleware())

	router.GET("/", func(c *gin.Context) {
		c.JSON(200, gin.H{"estado": "ok", "mensaje": "Hola mundo desde Golang con Gin Framework con GORM ORM"})
	})

	//custom error 404
	router.NoRoute(func(c *gin.Context) {
		c.JSON(404, gin.H{"estado": "error", "message": "Recurso no disponible"})
	})
	
	//rutas
	router.GET("/ejemplo", rutas.Ejemplo_get)

	//inicio servidor
	router.Run("0.0.0.0:" + os.Getenv("PORT"))
}

func initializeKafkaWithRetry(brokers []string, maxRetries int, delay time.Duration) error {
	var lastErr error
	for i := 0; i < maxRetries; i++ {
		log.Printf("Attempting to initialize Kafka (attempt %d/%d)", i+1, maxRetries)
		
		err := kafka.InitKafka(brokers)  // Cambiar: services.InitKafka → kafka.InitKafka
		if err == nil {
			log.Println("Kafka iniciado exitosamente")
			return nil
		}
		
		lastErr = err
		log.Printf("Kafka initialization failed: %v. Retrying in %v", err, delay)
		time.Sleep(delay)
	}
	
	return lastErr
}

func corsMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Writer.Header().Set("Access-Control-Allow-Origin", "*")
		c.Writer.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE")
		c.Writer.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")

		if c.Request.Method == "OPTIONS" {
			c.AbortWithStatus(204)
			return
		}

		c.Next()
	}
}