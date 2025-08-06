package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsConfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/cloudwatch"
	cwTypes "github.com/aws/aws-sdk-go-v2/service/cloudwatch/types"
	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	"k8s.io/client-go/util/homedir"
	"k8s.io/klog/v2"
)

var (
	logger           *slog.Logger
	targetPods       []string
	targetMetricName string
	targetNamespace  string
	namespace        string
	retryPeriod      = 5 * time.Second
)

func main() {
	klog.SetLogger(logr.Discard())
	logger = setupLogger()

	ctx, cancel := context.WithCancel(context.Background())
	go handleShutdown(cancel)

	k8sClient, err := newKubeClient()
	if err != nil {
		logger.Error("Failed to create Kubernetes client", "error", err)
		os.Exit(1)
	}

	cwClient, err := newAWSClient(ctx)
	if err != nil {
		logger.Error("Failed to create AWS CloudWatch client", "error", err)
		os.Exit(1)
	}

	// Optionally filter events by pod names
	if tp := os.Getenv("TARGET_PODS"); tp != "" {
		targetPods = strings.Split(tp, ",")
		logger.Info("Watching only for pod names which contain the following strings", "pods", targetPods)
	} else {
		logger.Info("No TARGET_PODS environment variable set, watching all pods")
	}

	targetMetricName = os.Getenv("TARGET_METRIC_NAME")
	if targetMetricName == "" {
		targetMetricName = "Evictions"
		logger.Info("TARGET_METRIC_NAME environment variable is not set, defaulting to 'Evictions'")
	}

	targetNamespace = os.Getenv("TARGET_METRIC_NAMESPACE")
	if targetNamespace == "" {
		targetNamespace = "K8s"
		logger.Info("TARGET_METRIC_NAMESPACE environment variable is not set, defaulting to 'K8s'")
	}

	namespace = os.Getenv("NAMESPACE")
	if namespace == "" {
		logger.Info("NAMESPACE environment variable is not set")
		os.Exit(1)
	}

	// Start the web server for Kubernetes health probes
	go healthServer()

	// Start leadership election
	startLeaderElection(ctx, k8sClient, cwClient)
}

// setupLogger initializes the logger with the specified log level from the environment variable LOG_LEVEL
func setupLogger() *slog.Logger {
	// Increase klog log level to avoid logs being written from the leader election library
	klog.InitFlags(nil)
	_ = flag.Set("alsologtostderr", "false")
	_ = flag.Set("stderrthreshold", "ERROR") // only ERROR and above
	_ = flag.Set("v", "0")

	level := slog.LevelInfo
	if lvl := os.Getenv("LOG_LEVEL"); lvl != "" {
		switch strings.ToUpper(lvl) {
		case "DEBUG":
			level = slog.LevelDebug
		case "INFO":
			level = slog.LevelInfo
		case "WARN":
			level = slog.LevelWarn
		case "ERROR":
			level = slog.LevelError
		default:
			fmt.Printf("Invalid LOG_LEVEL: %s, defaulting to INFO\n", lvl)
		}
	}

	handler := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level})
	return slog.New(handler)
}

// handleShutdown listens for termination signals and gracefully shuts down the application
func handleShutdown(cancelFunc context.CancelFunc) {
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
	sig := <-sigCh
	logger.Info("Received shutdown signal", "signal", sig)
	cancelFunc()
}

// newKubeClient creates a Kubernetes client based on the environment (local kubeconfig or in-cluster config)
func newKubeClient() (*kubernetes.Clientset, error) {
	var config *rest.Config
	var err error

	// Use a context from the local kubeconfig file if set (running locally), otherwise expect to be running in a K8s cluster
	if k8sContext := os.Getenv("KUBE_CONTEXT"); k8sContext != "" {
		logger.Info("Using local kubeconfig context", "context", k8sContext)
		localConfigFile := filepath.Join(homedir.HomeDir(), ".kube", "config")
		loadingRules := &clientcmd.ClientConfigLoadingRules{ExplicitPath: localConfigFile}
		overrides := &clientcmd.ConfigOverrides{CurrentContext: k8sContext}
		clientConfig := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loadingRules, overrides)
		config, err = clientConfig.ClientConfig()
		if err != nil {
			return nil, fmt.Errorf("building K8s client config from the local host: %w", err)
		}
		return kubernetes.NewForConfig(config)
	}

	config, err = rest.InClusterConfig()
	if err != nil {
		return nil, fmt.Errorf("building K8s client config from the cluster: %w", err)
	}
	return kubernetes.NewForConfig(config)
}

// newAWSClient creates a new AWS CloudWatch client
func newAWSClient(ctx context.Context) (*cloudwatch.Client, error) {
	cfg, err := awsConfig.LoadDefaultConfig(ctx)
	if err != nil {
		return nil, fmt.Errorf("unable to load AWS SDK config, %w", err)
	}

	return cloudwatch.NewFromConfig(cfg), nil
}

// startLeaderElection starts the leader election process
func startLeaderElection(ctx context.Context, k8sClient *kubernetes.Clientset, cwClient *cloudwatch.Client) {
	hostname, err := os.Hostname()
	if err != nil {
		logger.Error("Failed to get hostname for leader election ID", "error", err)
		os.Exit(1)
	}

	identity := fmt.Sprintf("%s-%d", hostname, os.Getpid())

	lock, err := resourcelock.New(
		resourcelock.LeasesResourceLock,
		namespace,
		"event-watcher-leader",
		k8sClient.CoreV1(),
		k8sClient.CoordinationV1(),
		resourcelock.ResourceLockConfig{
			Identity: identity,
		},
	)
	if err != nil {
		logger.Error("Failed to create resource lock", "error", err)
		os.Exit(1)
	}

	config := leaderelection.LeaderElectionConfig{
		Lock:            lock,
		ReleaseOnCancel: true,
		LeaseDuration:   time.Second * 15,
		RenewDeadline:   time.Second * 10,
		RetryPeriod:     time.Second * 2,
		Callbacks: leaderelection.LeaderCallbacks{
			// Context is cancelled by the package when the leadership is lost
			OnStartedLeading: func(ctx context.Context) {
				logger.Info("Became the leader, starting event watcher")
				watchEvents(ctx, k8sClient, cwClient)
			},
			OnStoppedLeading: func() {
				logger.Info("No longer the leader, stopping event watcher")
			},
			OnNewLeader: func(newIdentity string) {
				if newIdentity == identity {
					return
				}
				logger.Info("New leader elected", "leader", newIdentity)
			},
		},
	}

	logger.Info("Starting leader election", "identity", identity, "namespace", namespace)
	leaderelection.RunOrDie(ctx, config)
}

// watchEvents starts a watcher for Kubernetes events and pushes relevant events to AWS CloudWatch
func watchEvents(ctx context.Context, clientSet *kubernetes.Clientset, cwClient *cloudwatch.Client) {
	resourceVersion := ""

	for {
		select {
		case <-ctx.Done():
			logger.Info("Watcher terminated")
			return

		default:
			if err := runWatcher(ctx, clientSet, cwClient, &resourceVersion); err != nil {
				logger.Warn("Watcher stopped, restarting...", "error", err)
				time.Sleep(retryPeriod)
			}
		}
	}
}

// runWatcher sets up a Kubernetes event watcher and processes events of interest
func runWatcher(ctx context.Context, clientSet *kubernetes.Clientset, cwClient *cloudwatch.Client, resourceVersion *string) error {
	if *resourceVersion == "" {
		initialResults, err := clientSet.CoreV1().Events("").List(ctx, metav1.ListOptions{})
		if err != nil {
			return fmt.Errorf("failed to list initial events to establish the resource version: %w", err)
		}
		*resourceVersion = initialResults.ResourceVersion
		logger.Debug("Initial events fetched", "resourceVersion", *resourceVersion)
	}

	opts := metav1.ListOptions{
		Watch:           true,
		ResourceVersion: *resourceVersion,
	}

	watcher, err := clientSet.CoreV1().Events("").Watch(ctx, opts)
	if err != nil {
		return fmt.Errorf("failed to start events watcher: %w", err)
	}
	defer watcher.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case event, ok := <-watcher.ResultChan():
			if !ok {
				return fmt.Errorf("watcher channel closed")
			}
			e, ok := event.Object.(*corev1.Event)
			if ok {
				*resourceVersion = e.ResourceVersion

				if found, matchedName := eventsOfInterest(e); found {
					logger.Debug("Event found",
						"type", e.Type,
						"kind", e.InvolvedObject.Kind,
						"namespace", e.InvolvedObject.Namespace,
						"name", e.InvolvedObject.Name,
						"reason", e.Reason,
						"message", e.Message)

					// Use the full pod name if we aren't filtering by specific strings (TARGET_PODS envar not set)
					if matchedName == "" {
						matchedName = e.InvolvedObject.Name
					}

					matchedName = strings.ToLower(strings.TrimSuffix(matchedName, "-"))

					err = pushCloudWatchEvent(ctx, cwClient, matchedName, e.InvolvedObject.Namespace)
					if err != nil {
						return fmt.Errorf("writing event to CloudWatch failed: %w", err)
					}
				}
			}
		}
	}
}

// eventsOfInterest checks if the event is of interest based on the pod name and reason
func eventsOfInterest(e *corev1.Event) (bool, string) {
	// Pod terminations
	if e.InvolvedObject.Kind == "Pod" && e.Reason == "Killing" {
		if len(targetPods) == 0 {
			return true, ""
		}

		if matchedName, found := containsPodName(e.InvolvedObject.Name); found {
			return true, matchedName
		}
	}

	return false, ""
}

// containsPodName checks if the pod name contains any of the target pod strings
func containsPodName(podName string) (string, bool) {
	for _, target := range targetPods {
		if strings.Contains(podName, target) {
			return target, true
		}
	}
	return "", false
}

// pushCloudWatchEvent sends a metric to AWS CloudWatch for the specified service and namespace
func pushCloudWatchEvent(ctx context.Context, cwClient *cloudwatch.Client, service, namespace string) error {
	data := &cloudwatch.PutMetricDataInput{
		Namespace: aws.String(targetNamespace),
		MetricData: []cwTypes.MetricDatum{
			{
				MetricName: aws.String(targetMetricName),
				Value:      aws.Float64(1),
				Unit:       cwTypes.StandardUnitCount,
				Dimensions: []cwTypes.Dimension{
					{
						Name:  aws.String("Service"),
						Value: aws.String(service),
					},
					{
						Name:  aws.String("Namespace"),
						Value: aws.String(namespace),
					},
				},
			},
		},
	}

	if _, err := cwClient.PutMetricData(ctx, data); err != nil {
		return fmt.Errorf("failed to push event to CloudWatch: %w", err)
	}

	return nil
}

// healthServer starts a simple HTTP server for K8s health probes
func healthServer() {
	http.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	logger.Info("Health endpoint listening on :8080")
	if err := http.ListenAndServe(":8080", nil); err != nil {
		logger.Error("Health server failed", "error", err)
	}
}
