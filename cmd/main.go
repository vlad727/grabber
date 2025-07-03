package main

import (
	"flag"
	_ "github.com/lib/pq"
	"grabber/pkg/datachecker"
	"grabber/pkg/datamanager"
	"grabber/pkg/handler"
	"grabber/pkg/image"
	"grabber/pkg/mongoinit"
	"grabber/pkg/rabbitmq/consumer"
	"log"
	"net/http"
	"os"
	"time"
)

const (
	port = ":9443"
)

var (
	tlscert, tlskey string

	logger = log.New(os.Stdout, "", log.LstdFlags|log.Lshortfile)
	// INFO:
	// ERROR:
)

func main() {

	// first get connection for mongodb
	err := mongoinit.GetMongoDBClient()
	if err != nil {
		log.Fatalf("Could not initialize MongoDB: %v", err)
	}

	// get data from API and insert to mongodb
	// what to do when we get "duplicate key"?
	// Exit from this function or just notify user?
	err = datamanager.DataManager()
	if err != nil {
		logger.Fatalf("ERROR: Failed manage data %v\n", err)
	}

	// handler, which one will be used to catch request from admission webhook
	registerHandlers()

	// logging
	logger.Println("INFO: Listening on " + port)
	logger.Println("INFO: The path is /grabber")

	// certs for listener
	flag.StringVar(&tlscert, "tlsCertFile", "/certs/tls.crt",
		"File containing a certificate for HTTPS.")
	flag.StringVar(&tlskey, "tlsKeyFile", "/certs/tls.key",
		"File containing a private key for HTTPS.")
	flag.Parse()

	// show tag and registry for pod images
	image.GetTag()

	// run listener in goroutine
	go func() {
		// listen https
		err = http.ListenAndServeTLS(port, tlscert, tlskey, nil)
		if err != nil {
			logger.Fatalf("ERROR: Failed to start server: %v", err)
		}
	}()

	// check data every 30 minute, if mongodb pod restarted we will collect data again
	// some errors with database connection or smt else
	go func() {
		for range time.Tick(30 * time.Minute) {
			client, err := mongoinit.InitMongoDB() // already initialized connection
			if err != nil {
				logger.Fatalf("ERROR: Failed to initialize database connection: %v", err)
			}

			err = datachecker.CheckData(client)
			if err != nil {
				logger.Printf("ERROR: Data check failed with error: %v", err)

				// Сбор новых данных при возникновении любой ошибки
				errCollect := datamanager.DataManager()
				if errCollect != nil {
					logger.Printf("ERROR: Failed to collect new data: %v", errCollect)
				}
			}
		}
	}()

	// rabbitmq consumer
	err = consumer.ConsumerRabbitmq()
	if err != nil {
		logger.Fatalf("ERROR: Failed to start consumer: %v", err)
	}
	// logging
	logger.Println("INFO: main passed")
}
func registerHandlers() {
	http.HandleFunc("/grabber", handler.Handler)
	//http.HandleFunc("/health", health.Health)
	//http.HandleFunc("/ver", image.GetTag)
}
