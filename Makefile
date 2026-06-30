HELM_RELEASE ?= kafka-test-app
CHART_DIR ?= ./chart

# Image settings (must already exist in your registry)
# Helm expects the full image repository including the image name.
IMAGE_NAME ?= kafka-test-app
IMAGE_REPOSITORY ?= ghcr.io/prog76/$(IMAGE_NAME)
IMAGE_TAG ?= latest

# Producer acks mode: "all" or "leader" (mapped to Kafka:Acks)
PRODUCER_ACKS ?= all
# Remote deployment env (must define Kafka__Brokers/Kafka__Topic/Strimzi*/Namespace)
ENV ?= dev
# Use env=dev|prod to select remote deployment settings.
SKAFFOLD_K8S_ENV ?= skaffold.k8s-$(ENV).env

KUBE_CONTEXT ?= $(shell kubectl config current-context 2>/dev/null)

.PHONY: help apply-k8s clean-k8s cleanup status dry-k8s auto-k8s template

help:
	@echo "Targets:"
	@echo "  make env=dev apply-k8s   DEV deploy (creates KafkaTopic via Strimzi)"
	@echo "  make env=prod apply-k8s  PROD deploy (app-only; no KafkaTopic interaction)"
	@echo "  make env=dev auto-k8s    DEV auto-deploy (skaffold watch)"
	@echo "  make env=prod auto-k8s   PROD auto-deploy (skaffold watch)"
	@echo "  make clean-k8s           Uninstall the Helm release we deploy (same release/namespace)"
	@echo "  make dry-k8s             Print rendered Helm templates for the remote deploy"
	@echo "  make status              Print current kubectl context"

status:
	@kubectl config current-context

apply-k8s:
	@echo "Deploying via skaffold (push+deploy) to remote Kubernetes (env=$(ENV), namespace from $(SKAFFOLD_K8S_ENV))"
	@bash -lc 'set -a; source "$(SKAFFOLD_K8S_ENV)"; set +a; export Kafka__Acks="$(PRODUCER_ACKS)"; \
	  echo "Using skaffold env: $(SKAFFOLD_K8S_ENV) (Namespace=$${Namespace}, StrimziCluster=$${StrimziCluster})"; \
	  skaffold run -p k8s -n "$${Namespace}" --kube-context "$${KubeContext:-$(KUBE_CONTEXT)}" --default-repo="$(SKAFFOLD_DEFAULT_REPO)" --status-check=false'

# Skaffold's --default-repo expects the base prefix (e.g. ghcr.io/<org>).
# Derive it from the full image repository.
SKAFFOLD_DEFAULT_REPO ?= $(patsubst %/$(IMAGE_NAME),%,$(IMAGE_REPOSITORY))

dry-k8s:
	@bash -lc 'set -a; source "$(SKAFFOLD_K8S_ENV)"; set +a; export Kafka__Acks="$(PRODUCER_ACKS)"; \
	  echo "Rendering Helm templates for $(HELM_RELEASE) (Namespace=$${Namespace})"; \
	  KafkaTopicEnabled="$${KafkaTopicEnabled:-true}"; PodMonitorEnabled="$${PodMonitorEnabled:-true}"; \
	  helm template $(HELM_RELEASE) $(CHART_DIR) \
		-f $(CHART_DIR)/values.yaml \
		--namespace "$${Namespace}" \
		--set image.repository=$(IMAGE_REPOSITORY) \
		--set image.tag=$(IMAGE_TAG) \
		--set kafka.brokers="$${Kafka__Brokers}" \
		--set kafka.topic="$${Kafka__Topic}" \
		--set producer.env.Kafka__Acks="$${Kafka__Acks}" \
		--set kafkaTopic.enabled="$${KafkaTopicEnabled}" \
		--set podMonitor.enabled="$${PodMonitorEnabled}" \
		--set kafkaTopic.cluster="$${StrimziCluster}" \
		--set kafkaTopic.namespace="$${StrimziNamespace}"'

template: dry-k8s

clean-k8s:
	@bash -lc 'set -a; source "$(SKAFFOLD_K8S_ENV)"; set +a; \
	  echo "Uninstalling Helm release '\''$(HELM_RELEASE)'\'' from namespace '\''$${Namespace}'\''"; \
	  helm uninstall "$(HELM_RELEASE)" -n "$${Namespace}" || true'

cleanup: clean-k8s

auto-k8s:
	@bash -lc 'set -a; source "$(SKAFFOLD_K8S_ENV)"; set +a; export Kafka__Acks="$(PRODUCER_ACKS)"; \
	  echo "Starting skaffold watch (profile=k8s) in namespace '\''$${Namespace}'\'' (context: $${KubeContext:-$(KUBE_CONTEXT)})"; \
	  skaffold dev -p k8s -n "$${Namespace}" --kube-context "$${KubeContext:-$(KUBE_CONTEXT)}" --default-repo="$(SKAFFOLD_DEFAULT_REPO)" --status-check=false'
