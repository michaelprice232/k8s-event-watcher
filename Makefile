KUBE_CONTEXT ?= docker-desktop
VERSION ?= latest

run:
	KUBE_CONTEXT=$(KUBE_CONTEXT) AWS_PROFILE=s NAMESPACE=default LOG_LEVEL=debug TARGET_PODS="nginx-,web-" go run main.go

build-and-push:
	docker buildx build --platform linux/amd64,linux/arm64 -t event-watcher .
	docker tag event-watcher 077439031059.dkr.ecr.eu-west-1.amazonaws.com/events-exporter:$(VERSION)
	docker push 077439031059.dkr.ecr.eu-west-1.amazonaws.com/events-exporter:$(VERSION)