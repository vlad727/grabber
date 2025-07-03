package handler

import (
	"encoding/json"
	"grabber/pkg/parserrouter"
	"k8s.io/api/admission/v1beta1"
	"log"
	"net/http"
	"os"
)

var (
	logger = log.New(os.Stdout, "", log.LstdFlags|log.Lshortfile)
	// INFO:
	// ERROR:
)

// Handler function get and parses request to API before resource creations
func Handler(w http.ResponseWriter, r *http.Request) {

	// var arReview with struct v1beta1.AdmissionReview{}
	arReview := v1beta1.AdmissionReview{}

	// decode arReview to json and check request
	if err := json.NewDecoder(r.Body).Decode(&arReview); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	} else if arReview.Request == nil {
		http.Error(w, "ERROR: invalid request body", http.StatusBadRequest)
		return
	}

	if arReview.Request.Name != "openshift-console-user-settings" {
		//logger.Println("INFO: Handler started")
	}

	// handler get message that namespace openshift-console-user-settings created
	// condition below for avoid any action with resource that namespace openshift-console-user-settings
	if arReview.Request.Name != "openshift-console-user-settings" {
		// parse resource kind
		err := parserrouter.ResourceParser(arReview)
		if err != nil {
			// failed to parse, marshal/unmarshal resource, stop execution
			logger.Fatalf("ERROR: Failed to parse arReview: %v", err)
		}
	}

	// object struct AdmissionResponse
	arReview.Response = &v1beta1.AdmissionResponse{
		UID:     arReview.Request.UID,
		Allowed: true,
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(&arReview)
}
