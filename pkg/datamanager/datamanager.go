package datamanager

import (
	"grabber/pkg/getdata"
	"grabber/pkg/insertdata"
	"grabber/pkg/mongoinit"
	"log"
	"os"
)

var (
	logger = log.New(os.Stdout, "", log.LstdFlags|log.Lshortfile)
	// INFO:
	// ERROR:
)

func DataManager() error {

	// logging
	logger.Println("INFO: Connected to database")

	// init mongodb connection and get mongodb client
	client, err := mongoinit.InitMongoDB()
	if err != nil {
		logger.Fatalf("ERROR: Failed to initialize database connection: %v", err)
	}

	// GET DATA FROM K8S API

	// get service accounts and namespaces
	slMapNsSa, err := getdata.GetNsSa()
	if err != nil {
		logger.Printf("ERROR: Failed to get namespace and service accounts: %v", err)
		return err
	}

	// get cluster role bindings and cluster roles
	mapCrbCr, err := getdata.GetCrbCr()
	if err != nil {
		logger.Printf("ERROR: Failed to get cluster role bindings: %v", err)
		return err
	}

	// get cluster role slice
	slClusterRole, err := getdata.GetClusterRole()
	if err != nil {
		logger.Printf("ERROR: Failed to get cluster roles: %v", err)
		return err
	}

	// Get role binding and role in [] slice of structs
	rbStruct, err := getdata.GetRoleBinding()
	if err != nil {
		logger.Printf("ERROR: Failed to get role bindings: %v", err)
		return err
	}
	// SET UNIQ INDEX

	err = insertdata.SetIndexNsSa(client)
	if err != nil {
		logger.Printf("ERROR: Failed to set index for namespace service account: %v\n", err)
		return err
	}
	err = insertdata.SetIndexCrbCr(client)
	if err != nil {
		logger.Printf("ERROR: Failed to set index for cluster role bindings and cluster roles: %v\n", err)
		return err
	}
	err = insertdata.SetIndexCr(client)
	if err != nil {
		logger.Printf("ERROR: Failed to set index for cluster roles: %v\n", err)
		return err
	}
	err = insertdata.SetIndexRb(client)
	if err != nil {
		logger.Printf("ERROR: Failed to set index for role bindings: %v\n", err)
		return err
	}
	// INSERT DATA TO DATABASE

	// insert namespace and service account
	err = insertdata.InsertNsSa(slMapNsSa, client)
	if err != nil {
		logger.Printf("ERROR: Failed to insert namespace and service accounts: %v", err)
		return err
	}
	// insert cluster role binding and cluster roles
	err = insertdata.InsertCrbCr(mapCrbCr, client)
	if err != nil {
		logger.Printf("ERROR: Failed to insert namespace and service accounts: %v", err)
		return err
	}
	// insert cluster roles
	err = insertdata.ClusterRoleInsert(slClusterRole, client)
	if err != nil {
		logger.Printf("ERROR: Failed to insert cluster role: %v", err)
		return err
	}
	// insert role bindings
	err = insertdata.RoleBindingInsert(rbStruct, client)
	if err != nil {
		logger.Printf("ERROR: Failed to insert role bindings: %v", err)
		return err
	}

	return nil
}
