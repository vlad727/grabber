package datachecker

import (
	"fmt"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"golang.org/x/net/context"
	"grabber/pkg/common"
	"grabber/pkg/getdata"
	"log"
	"os"
	"time"
)

var (
	logger = log.New(os.Stdout, "", log.LstdFlags|log.Lshortfile)
	// INFO:
	// ERROR:
	// WARNING:
)

func CheckData(client *mongo.Client) error {
	logger.Println("INFO: CheckData started")

	err := checkNsSa(client)
	if err != nil {
		return err
	}

	err = checkCr(client)
	if err != nil {
		return err
	}
	err = checkCrbCr(client)
	if err != nil {
		return err
	}

	err = checkRb(client)
	if err != nil {
		return err
	}

	return nil
}

func checkNsSa(client *mongo.Client) error {
	logger.Println("INFO: CheckNsSa started")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// ### Checking Namespace and ServiceAccount ###
	// choose database and collection
	collection := client.Database(common.Dbname).Collection(common.CollectNsSa)

	// get number of documents in the collection nssa
	numbersOfNsSa, err := collection.CountDocuments(ctx, bson.D{})

	// logging
	logger.Printf("INFO: %d documents found\n", numbersOfNsSa)
	if err != nil && err != mongo.ErrNoDocuments {
		return fmt.Errorf("Failed to count documents: %w", err)
	}

	// get serviceaccounts and their namespaces
	slMapsNsSa, err := getdata.GetNsSa()
	if err != nil {
		return fmt.Errorf("Failed to get ns-sa: %w", err)
	}
	if len(slMapsNsSa) != int(numbersOfNsSa) {
		logger.Printf("WARNING: Count mismatch - service accounts: %d, documents: %d\n", len(slMapsNsSa), numbersOfNsSa)
		return fmt.Errorf("Count mismatch between expected and actual values")
	}
	logger.Printf("INFO: collection namespace and service accounts ok \n")
	return nil
}

func checkCr(client *mongo.Client) error {
	logger.Println("INFO: CheckCr started")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// choose database and collection
	collection := client.Database(common.Dbname).Collection(common.CollectCr)

	// get number of documents in the collection nssa
	numbersOfCr, err := collection.CountDocuments(ctx, bson.D{})

	// logging
	logger.Printf("INFO: %d documents found\n", numbersOfCr)
	if err != nil && err != mongo.ErrNoDocuments {
		return fmt.Errorf("Failed to count documents: %w", err)
	}

	// get cluster roles numbers
	slCr, err := getdata.GetClusterRole()
	if err != nil {
		return fmt.Errorf("Failed to get cluster roles: %w", err)
	}
	if len(slCr) != int(numbersOfCr) {
		logger.Printf("WARNING: Count mismatch - cluster roles: %d, documents: %d\n", len(slCr), numbersOfCr)
		return fmt.Errorf("Count mismatch between expected and actual values")
	}
	logger.Printf("INFO: collection for cluster roles is ok \n")
	return nil
}

func checkCrbCr(client *mongo.Client) error {
	logger.Println("INFO: CheckCrbCr started")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// choose database and collection
	collection := client.Database(common.Dbname).Collection(common.CollectCrbCr)

	// get number of documents in the collection crbcr
	numbersOfCrbCr, err := collection.CountDocuments(ctx, bson.D{})

	// logging
	logger.Printf("INFO: %d documents found\n", numbersOfCrbCr)
	if err != nil && err != mongo.ErrNoDocuments {
		return fmt.Errorf("Failed to count documents: %w", err)
	}

	// get cluster roles numbers
	mapCrbCr, err := getdata.GetCrbCr()
	if err != nil {
		return fmt.Errorf("Failed to get cluster role binding and their cluster roles: %w", err)
	}
	if len(mapCrbCr) != int(numbersOfCrbCr) {
		logger.Printf("WARNING: Count mismatch - cluster role bindings and their cluster roles: %d, documents: %d\n", len(mapCrbCr), numbersOfCrbCr)
		return fmt.Errorf("Count mismatch between expected and actual values")
	}
	logger.Printf("INFO: collection for cluster role bindings and cluster roles is ok \n")
	return nil
}

func checkRb(client *mongo.Client) error {
	logger.Println("INFO: CheckRb started")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// choose database and collection
	collection := client.Database(common.Dbname).Collection(common.CollectRb)

	// get number of documents in the collection crbcr
	numbersOfRb, err := collection.CountDocuments(ctx, bson.D{})

	// logging
	logger.Printf("INFO: %d documents found\n", numbersOfRb)
	if err != nil && err != mongo.ErrNoDocuments {
		return fmt.Errorf("Failed to count documents: %w", err)
	}

	// get cluster roles numbers
	slRb, err := getdata.GetRoleBinding()
	if err != nil {
		return fmt.Errorf("Failed to get rolebindings: %w", err)
	}
	if len(slRb) != int(numbersOfRb) {
		logger.Printf("WARNING: Count mismatch - rolebindings: %d, documents: %d\n", len(slRb), numbersOfRb)
		return fmt.Errorf("Count mismatch between expected and actual values")
	}
	logger.Printf("INFO: collection for rolebindings is ok \n")
	return nil
}
