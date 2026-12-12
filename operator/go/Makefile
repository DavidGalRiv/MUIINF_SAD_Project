# controller-gen runs through `go run`, so nothing has to be installed.
CONTROLLER_GEN = go run sigs.k8s.io/controller-tools/cmd/controller-gen@v0.23.0
IMG ?= sad/workerpool-operator:dev
CLUSTER ?= termproject

generate:            ## DeepCopy methods, CRD and ClusterRole from the markers
	$(CONTROLLER_GEN) object paths=./...
	$(CONTROLLER_GEN) crd paths=./... output:crd:dir=../../config/crd
	$(CONTROLLER_GEN) rbac:roleName=workerpool-operator paths=./... output:rbac:dir=../../config/rbac

build: generate
	go build -o bin/operator .

image:
	docker build -t $(IMG) .
	kind load docker-image $(IMG) --name $(CLUSTER)

run: generate        ## run outside the cluster against the current kubeconfig (port-forward NATS first)
	go run . --nats-url=nats://localhost:4222

.PHONY: generate build image run
