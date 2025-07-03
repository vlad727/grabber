package mongoinit

import (
	"fmt"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"golang.org/x/net/context"
	"log"
	"os"
)

const (
	port = 27017 // MongoDB default port
)

var (
	logger = log.New(os.Stdout, "", log.LstdFlags|log.Lshortfile)
	// INFO:
	// ERROR:
)

var globalClient *mongo.Client

// Exported function that returns the shared MongoDB client
func InitMongoDB() (*mongo.Client, error) {
	return globalClient, nil
}

func GetMongoDBClient() error {
	host := os.Getenv("SERVICE_MONGODB")
	uri := fmt.Sprintf("mongodb://%s:27017", host)
	opts := options.Client().ApplyURI(uri)

	client, err := mongo.Connect(context.TODO(), opts)
	if err != nil {
		return err
	}

	err = client.Ping(context.TODO(), nil)
	if err != nil {
		return err
	}

	globalClient = client
	logger.Println("Connected to MongoDB successfully.")
	return nil
}

/*
// MongoInit func connect to mongodb and return mongo client
func MongoInit() (client *mongo.Client, err error) {

	// get env variables | MongoDB host
	hostname := os.Getenv("SERVICE_MONGODB")

	logger.Printf("INFO: Connecting to mongodb with hostname: %s and port: %d", hostname, port)

	// set mongodb connection URI
	uri := fmt.Sprintf("mongodb://%s:%d", hostname, port)

	// mongodb connection settings
	clientOptions := options.Client().ApplyURI(uri)

	// get mongodb client
	client, err = mongo.Connect(context.TODO(), clientOptions)
	if err != nil {
		logger.Fatal(err)
	}

	// check connection to mongodb with loop
	for i := 0; i < 5; i++ {
		// Check with ping
		err = client.Ping(context.TODO(), nil)
		if err != nil {
			logger.Printf("INFO: Failed to connect to mongodb: %v\n", err)
			time.Sleep(time.Second)
			continue
		}

		return client, nil
	}
	// If not connected, return error
	return nil, fmt.Errorf("Failed to establish a connection to the database after multiple attempts")
}

*/
