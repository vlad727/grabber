package image

import (
	"context"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"log"
	"os"
)

var (
	logger = log.New(os.Stdout, "", log.LstdFlags|log.Lshortfile)
	// INFO:
	// ERROR:
)

// GetTag returns the image of the manager-crbc image
func GetTag() {

	// inside cluster client, creates the in-cluster config
	config, _ := rest.InClusterConfig()
	// creates the clientset
	clientset, _ := kubernetes.NewForConfig(config)

	// namespace name
	namespaceName := "manager-crbc"

	// get pod images tag
	imageTag, err := clientset.CoreV1().Pods(namespaceName).List(context.TODO(), metav1.ListOptions{})
	if err != nil {
		log.Printf("ERROR: Failed to get pod: %v", err)
	}

	var slImages []string

	// iterate over struct to get image tag
	for _, pod := range imageTag.Items {
		for _, container := range pod.Spec.Containers {
			slImages = append(slImages, container.Image)
		}
	}
	for _, tag := range slImages {
		logger.Printf("INFO: %s", tag)
	}
	/*// logging
	log.Println(slImages[1])
	log.Println(r.Header.Get("User-Agent"))
		//
		switch r.Header.Get("Accept") {
		case "application/json":
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(slImages)
		default:
			html := "<html><body><ul>"
			for _, img := range slImages {
				html += "<li>" + img + "</li>"
			}
			html += "</ul></body></html>"
			w.WriteHeader(http.StatusOK)
			w.Write([]byte(html))
		}

	*/
}
