COMPOSE := docker compose -f deploy/docker-compose.yml
# Stack load test = stack dev + override (nới rate limit, giới hạn CPU/RAM, container k6)
LOADTEST_COMPOSE := $(COMPOSE) -f deploy/docker-compose.loadtest.yml

INVENTORY_DB_URL ?= postgres://app:app@localhost:5440/inventory_db?sslmode=disable
INVENTORY_MIGRATIONS := services/inventory/migrations
GATEWAY_DB_URL ?= postgresql://app:app@localhost:5440/auth_db
CATALOG_DB_URL ?= postgresql://app:app@localhost:5440/catalog_db
PAYMENT_DB_URL ?= postgresql://app:app@localhost:5440/payment_db
ORDER_DB_URL ?= postgres://app:app@localhost:5440/order_db?sslmode=disable
ORDER_MIGRATIONS := services/order/migrations

.PHONY: up down reset logs ps proto proto-lint sqlc migrate migrate-inventory migrate-inventory-down migrate-inventory-new migrate-gateway migrate-catalog migrate-payment migrate-order migrate-order-down migrate-order-new test test-short test-inventory test-order test-gateway test-catalog test-payment e2e web web-build loadtest-up loadtest-down seed loadtest verify k8s-up k8s-down k8s-infra k8s-psql k8s-rpk k8s-images k8s-deploy k8s-e2e k8s-lbtest k8s-loadtest-image k8s-seed k8s-loadtest k8s-verify k8s-chaos

up:
	$(COMPOSE) up -d --build --wait

down:
	$(COMPOSE) down

reset:
	$(COMPOSE) down -v

logs:
	$(COMPOSE) logs -f

ps:
	$(COMPOSE) ps

proto-lint:
	cd proto && buf lint

proto: proto-lint
	cd proto && buf generate
	cd gen/go && go mod tidy

# Chạy migration của mọi service (compose cũng tự chạy khi `make up`)
migrate: migrate-inventory migrate-order migrate-gateway migrate-catalog migrate-payment

migrate-inventory:
	migrate -path $(INVENTORY_MIGRATIONS) -database "$(INVENTORY_DB_URL)" up

# Lùi 1 migration
migrate-inventory-down:
	migrate -path $(INVENTORY_MIGRATIONS) -database "$(INVENTORY_DB_URL)" down 1

# Tạo file migration mới: make migrate-inventory-new name=add_xxx
migrate-inventory-new:
	migrate create -ext sql -dir $(INVENTORY_MIGRATIONS) -seq $(name)

migrate-order:
	migrate -path $(ORDER_MIGRATIONS) -database "$(ORDER_DB_URL)" up

migrate-order-down:
	migrate -path $(ORDER_MIGRATIONS) -database "$(ORDER_DB_URL)" down 1

migrate-order-new:
	migrate create -ext sql -dir $(ORDER_MIGRATIONS) -seq $(name)

migrate-gateway: export DATABASE_URL = $(GATEWAY_DB_URL)
migrate-gateway:
	cd services/gateway && npx prisma migrate deploy

migrate-catalog: export DATABASE_URL = $(CATALOG_DB_URL)
migrate-catalog:
	cd services/catalog && npx prisma migrate deploy

migrate-payment: export DATABASE_URL = $(PAYMENT_DB_URL)
migrate-payment:
	cd services/payment && npx prisma migrate deploy

# sqlc chạy qua Docker (mỗi service Go có sqlc.yaml riêng). Trong Git Bash cần MSYS_NO_PATHCONV=1.
sqlc:
	docker run --rm -v "$(CURDIR)/services/inventory:/src" -w /src sqlc/sqlc:1.27.0 generate
	docker run --rm -v "$(CURDIR)/services/order:/src" -w /src sqlc/sqlc:1.27.0 generate

# Integration/e2e test dùng testcontainers (cần Docker đang chạy). Service Nest cần Node 24 (.nvmrc).
test: test-inventory test-order test-gateway test-catalog test-payment

test-inventory:
	cd services/inventory && go test -race ./...

test-order:
	cd services/order && go test -race ./...

test-gateway:
	cd services/gateway && npx prisma generate && npm test && npm run test:e2e

test-catalog:
	cd services/catalog && npx prisma generate && npm test && npm run test:e2e

test-payment:
	cd services/payment && npx prisma generate && npm test && npm run test:e2e

# Chỉ unit test, bỏ qua test cần container
test-short:
	cd services/inventory && go test -short ./...
	cd services/order && go test -short ./...
	cd services/gateway && npm test
	cd services/catalog && npm test
	cd services/payment && npm test

# Luồng end-to-end (Phase 1 + tạo đơn + thanh toán + Saga) qua gateway trên stack đang chạy (`make up`). Folder
# Expiry và Payment timeout chỉ chạy khi stack dựng với TTL ngắn, vd `HOLD_TTL=15s PAYMENT_TIMEOUT=20s make up`.
e2e:
	postman collection run postman/ticketing-phase1.postman_collection.json

# Giao diện demo (web/, React + Vite). Dev server ở http://localhost:5173, proxy /api -> :3000, /pay -> :3001
# nên cần stack đang chạy (`make up`). `make up` cũng dựng sẵn bản build tĩnh ở http://localhost:4000.
web:
	cd web && npm install && npm run dev

web-build:
	cd web && npm install && npm run build

# ---- Phase 3: load test (loadtest/) ----
# Quy trình: `make loadtest-up` (một lần) -> `make seed` -> `make loadtest script=contention` -> `make verify`.
# Mỗi lần seed tạo một event mới 100 ghế + 5.000 user có JWT ký sẵn; nên seed lại trước mỗi lần chạy k6.
# k6 chạy trong container (không cần cài), kết quả JSON ghi vào loadtest/results/.
# Gateway chạy GATEWAY_REPLICAS (mặc định 3) replica sau nginx (gateway-lb giữ cổng 3000 ở host).
loadtest-up:
	$(LOADTEST_COMPOSE) up -d --build --wait --remove-orphans

# Quay về stack dev: `make loadtest-down && make up` (giữ nguyên volume, khác `make reset`)
loadtest-down:
	$(LOADTEST_COMPOSE) down --remove-orphans

seed:
	node loadtest/seed.mjs

# Tham số k6 truyền qua biến môi trường, vd: VUS=2000 HOT_SEATS=20 make loadtest script=contention
# hoặc open model (đo latency ở tải bền vững): RATE=1500 make loadtest script=contention
# Luồng Saga trọn vẹn: VUS=300 MIX=70,20,10,0 make loadtest script=full_flow (xem đầu file full_flow.js)
# Spike cần rate limit THẬT: `RATE_LIMIT_HOLD=10 make loadtest-up` rồi `make loadtest script=spike`
# (script tự thăm dò và dừng nếu gateway còn rate limit nới); xong thì `make loadtest-up` để nới lại.
script ?= contention
loadtest:
	MSYS_NO_PATHCONV=1 $(LOADTEST_COMPOSE) run --rm \
		-e VUS -e RATE -e DURATION -e HOT_SEATS -e SEATS_PER_HOLD -e THINK_MS \
		-e MIX -e POLL_MS -e INTENT_WAIT_MS -e SETTLE_WAIT_MS -e LATE_MARGIN_MS -e GRACEFUL_STOP \
		-e PEAK -e RAMP -e HOLD_PEAK -e RATE_LIMIT_HOLD -e RATE_LIMIT_WINDOW_SEC -e RECOVERY_RATE -e RECOVERY_FOR \
		k6 run --summary-export /loadtest/results/$(script).json /loadtest/k6/$(script).js

verify:
	node loadtest/verify.mjs

# ---- Phase 4: Kubernetes trên kind (deploy/k8s/) ----
# Tắt stack compose trước (`make down`) để đủ RAM. Mọi lệnh kubectl ghim context của cluster kind
# để không lỡ tay apply vào cluster khác.
K8S_CLUSTER := ticketing
KUBECTL := kubectl --context kind-$(K8S_CLUSTER)
K8S_NS := ticketing

# Ingress controller (ghim phiên bản chart). Traefik thay cho ingress-nginx đã ngừng bảo trì.
TRAEFIK_CHART := 43.2.0
# Nguồn số liệu CPU/RAM cho HPA và `kubectl top`
METRICS_SERVER_CHART := 3.14.0
# CNI thay kindnet để NetworkPolicy có hiệu lực (xem deploy/k8s/kind-config.yaml).
CALICO_VERSION := v3.33.1

# Tạo cluster nếu chưa có (1 control-plane + 2 worker) cùng CNI Calico, rồi cài Traefik lên node control-plane
# (nhận cổng 80 của máy host, xem deploy/k8s/infra/traefik-values.yaml).
k8s-up:
	@kind get clusters | grep -qx $(K8S_CLUSTER) || kind create cluster --config deploy/k8s/kind-config.yaml
	$(KUBECTL) apply --server-side -f https://raw.githubusercontent.com/projectcalico/calico/$(CALICO_VERSION)/manifests/calico.yaml >/dev/null
	$(KUBECTL) -n kube-system rollout status daemonset/calico-node --timeout=5m
	$(KUBECTL) wait --for=condition=Ready node --all --timeout=3m
	@helm repo list 2>/dev/null | grep -q '^traefik' || helm repo add traefik https://traefik.github.io/charts
	helm upgrade --install traefik traefik/traefik --version $(TRAEFIK_CHART) \
		--kube-context kind-$(K8S_CLUSTER) -n traefik --create-namespace \
		-f deploy/k8s/infra/traefik-values.yaml --wait --timeout 5m
	@helm repo list 2>/dev/null | grep -q '^metrics-server' || helm repo add metrics-server https://kubernetes-sigs.github.io/metrics-server/
	helm upgrade --install metrics-server metrics-server/metrics-server --version $(METRICS_SERVER_CHART) \
		--kube-context kind-$(K8S_CLUSTER) -n kube-system \
		-f deploy/k8s/infra/metrics-server-values.yaml --wait --timeout 5m

# Xóa cả cluster, kể cả mọi PVC/dữ liệu
k8s-down:
	kind delete cluster --name $(K8S_CLUSTER)

# Chart Redpanda ghim phiên bản; đổi thì sửa cả image của deploy/k8s/infra/redpanda-topics-job.yaml
REDPANDA_CHART := 26.3.2

# Postgres + Redis (kustomize), Redpanda (Helm) rồi Job tạo topic.
# --load-restrictor: init.sql dùng chung với compose nằm ngoài deploy/k8s/infra
k8s-infra:
	@test -f deploy/k8s/infra/postgres/postgres.env || cp deploy/k8s/infra/postgres/postgres.env.example deploy/k8s/infra/postgres/postgres.env
	$(KUBECTL) kustomize --load-restrictor LoadRestrictionsNone deploy/k8s/infra | $(KUBECTL) apply -f -
	$(KUBECTL) -n $(K8S_NS) rollout status statefulset/postgres --timeout=180s
	$(KUBECTL) -n $(K8S_NS) rollout status deployment/redis --timeout=120s
	@helm repo list 2>/dev/null | grep -q '^redpanda' || helm repo add redpanda https://charts.redpanda.com
	helm upgrade --install redpanda redpanda/redpanda --version $(REDPANDA_CHART) \
		--kube-context kind-$(K8S_CLUSTER) -n $(K8S_NS) \
		-f deploy/k8s/infra/redpanda-values.yaml --wait --timeout 10m
	$(KUBECTL) -n $(K8S_NS) delete job redpanda-topics --ignore-not-found
	$(KUBECTL) apply -f deploy/k8s/infra/redpanda-topics-job.yaml
	@$(KUBECTL) -n $(K8S_NS) wait --for=condition=complete job/redpanda-topics --timeout=180s \
		|| { $(KUBECTL) -n $(K8S_NS) logs job/redpanda-topics --tail=30; exit 1; }
	@$(KUBECTL) -n $(K8S_NS) logs job/redpanda-topics

# rpk trong pod broker, vd: make k8s-rpk args="topic list"
k8s-rpk:
	$(KUBECTL) -n $(K8S_NS) exec redpanda-0 -c redpanda -- rpk $(args)

# psql vào Postgres trong cluster (Git Bash/mintty có thể cần thêm `winpty` ở đầu)
k8s-psql:
	$(KUBECTL) -n $(K8S_NS) exec -it postgres-0 -- psql -U app

# Service có manifest trong deploy/k8s/base. Service Nest có thêm image <svc>-migrate (target
# `migrate` của Dockerfile, chứa prisma CLI); service Go migrate bằng chính binary.
K8S_SERVICES := inventory order catalog payment gateway
K8S_NEST := catalog payment gateway
K8S_BUILD := deploy/k8s/.build
# Overlay cho make k8s-deploy: dev (mặc định, 1 bản mỗi service), loadtest, hoặc base (2 bản).
K8S_ENV ?= dev

# Build image rồi nạp thẳng vào các node của kind (không cần registry). Tag = git SHA, thêm
# -dirty-<giờ> khi còn thay đổi chưa commit, để mỗi lần build là một tag mới và rollout luôn
# có thay đổi thật (không dùng :latest). Tag được ghi vào $(K8S_BUILD)/tag cho k8s-deploy.
k8s-images:
	@mkdir -p $(K8S_BUILD)
	@tag=$$(git rev-parse --short HEAD); \
	if [ -n "$$(git status --porcelain)" ]; then tag=$$tag-dirty-$$(date +%Y%m%d%H%M%S); fi; \
	imgs=""; \
	for s in $(K8S_SERVICES); do \
		echo ">> ticketing/$$s:$$tag"; \
		docker build -q -t ticketing/$$s:$$tag -f services/$$s/Dockerfile . || exit 1; \
		imgs="$$imgs ticketing/$$s:$$tag"; \
	done; \
	for s in $(K8S_NEST); do \
		echo ">> ticketing/$$s-migrate:$$tag"; \
		docker build -q --target migrate -t ticketing/$$s-migrate:$$tag -f services/$$s/Dockerfile . || exit 1; \
		imgs="$$imgs ticketing/$$s-migrate:$$tag"; \
	done; \
	kind load docker-image $$imgs --name $(K8S_CLUSTER) || exit 1; \
	echo $$tag > $(K8S_BUILD)/tag

# Sinh $(K8S_BUILD)/kustomization.yaml (base + tag image), chạy các Job migrate tới Complete
# (Job không sửa được nên xóa Job cũ trước), rồi mới apply phần còn lại và chờ rollout.
# Secret của app: deploy/k8s/base/<svc>/secret.env (gitignore) được tạo một lần từ secret.env.example,
# mỗi __RANDOM__ thay bằng 32 byte hex ngẫu nhiên. Đã có file thì giữ nguyên.
k8s-deploy:
	@test -f $(K8S_BUILD)/tag || { echo "chưa có image: chạy make k8s-images trước"; exit 1; }
	@for ex in deploy/k8s/base/*/secret.env.example; do \
		f=$${ex%.example}; [ -f "$$f" ] && continue; \
		while IFS= read -r line; do \
			case "$$line" in *__RANDOM__*) line=$${line//__RANDOM__/$$(openssl rand -hex 32)};; esac; \
			printf '%s\n' "$$line"; \
		done < "$$ex" > "$$f"; echo ">> tạo $$f"; \
	done
	@tag=$$(cat $(K8S_BUILD)/tag); { \
		echo "# Sinh bởi make k8s-deploy, không sửa tay."; \
		echo "apiVersion: kustomize.config.k8s.io/v1beta1"; \
		echo "kind: Kustomization"; \
		if [ "$(K8S_ENV)" = base ]; then echo "resources: [../base]"; else echo "resources: [../overlays/$(K8S_ENV)]"; fi; \
		echo "images:"; \
		for s in $(K8S_SERVICES); do printf '  - name: ticketing/%s\n    newTag: "%s"\n' $$s $$tag; done; \
		for s in $(K8S_NEST); do printf '  - name: ticketing/%s-migrate\n    newTag: "%s"\n' $$s $$tag; done; \
	} > $(K8S_BUILD)/kustomization.yaml; echo ">> image tag $$tag, overlay $(K8S_ENV)"
	$(KUBECTL) -n $(K8S_NS) delete job -l app.kubernetes.io/component=migrate --ignore-not-found
	$(KUBECTL) apply -k $(K8S_BUILD) -l app.kubernetes.io/component=migrate
	@$(KUBECTL) -n $(K8S_NS) wait --for=condition=complete job -l app.kubernetes.io/component=migrate --timeout=180s \
		|| { $(KUBECTL) -n $(K8S_NS) logs -l app.kubernetes.io/component=migrate --tail=20; exit 1; }
	$(KUBECTL) apply -k $(K8S_BUILD)
	@for s in $(K8S_SERVICES); do $(KUBECTL) -n $(K8S_NS) rollout status deployment/$$s --timeout=180s || exit 1; done

# Postman collection qua ingress (http://localhost/api, /pay). Folder 8, 9 cần HOLD_TTL/PAYMENT_TIMEOUT
# ngắn nên không chạy ở đây (giống `make e2e` với stack compose mặc định).
k8s-e2e:
	postman collection run postman/ticketing-phase1.postman_collection.json \
		--env-var "baseUrl=http://localhost/api" --env-var "paymentUrl=http://localhost/pay" \
		-i "0. Health" -i "1. Auth" -i "2. Admin catalog" -i "3. Browse (public)" \
		-i "4. Holds" -i "5. Orders" -i "6. Payment" -i "7. Saga"

# Kiểm thử B5 (cần một event đã publish, vd sau make k8s-e2e), xem deploy/k8s/test/lbtest.sh:
#   make k8s-lbtest                                  đo RPC mỗi pod inventory nhận (vd sau `kubectl scale deploy/inventory --replicas=3`)
#   make k8s-lbtest mode=roll deploys="inventory gateway"   rolling restart giữa lúc tải, đếm request lỗi
mode ?= count
k8s-lbtest:
	bash deploy/k8s/test/lbtest.sh $(mode) $(deploys)

# Load test Phase 3 chạy trong cluster (B7), xem deploy/k8s/loadtest/run.sh. Nên deploy overlay
# loadtest trước (rate limit nới, nhiều replica, PAYMENT_TIMEOUT 30s):
#   K8S_ENV=loadtest make k8s-deploy
#   make k8s-seed && make k8s-loadtest script=contention && make k8s-verify
#   make k8s-seed && make k8s-loadtest script=full_flow && make k8s-verify
# spike cần rate limit thật cho route giữ ghế (env ghi đè envFrom của ConfigMap, gây rolling update):
#   $(KUBECTL) -n $(K8S_NS) set env deploy/gateway RATE_LIMIT_HOLD=10
#   make k8s-seed && make k8s-loadtest script=spike && make k8s-verify
#   $(KUBECTL) -n $(K8S_NS) set env deploy/gateway RATE_LIMIT_HOLD-      (trả lại mức nới của overlay)
# Tham số k6/seed đặt như ở compose, vd VUS=2000 make k8s-loadtest script=contention.
# Image tag cố định "local" (không đẩy đi đâu): kind load chỉ nạp lại khi nội dung đổi.
k8s-loadtest-image:
	docker build -q -t ticketing/loadtest:local loadtest
	kind load docker-image ticketing/loadtest:local --name $(K8S_CLUSTER) | grep -v "already present" || true

k8s-seed: k8s-loadtest-image
	bash deploy/k8s/loadtest/run.sh seed

k8s-loadtest: k8s-loadtest-image
	bash deploy/k8s/loadtest/run.sh k6 $(script)

k8s-verify: k8s-loadtest-image
	bash deploy/k8s/loadtest/run.sh verify

# Sự cố giữa lúc tải (B8), xem deploy/k8s/test/chaos.sh; cần overlay loadtest. Mỗi lần tự seed + verify.
#   make k8s-chaos scenario=roll                         rolling restart inventory rồi gateway (contention 500 req/s)
#   SCRIPT=full_flow make k8s-chaos scenario=roll deploys="order payment catalog"   restart giữa luồng Saga
#   make k8s-chaos scenario=saga                         kill cứng pod order, payment giữa full_flow
#   make k8s-chaos scenario=redis                        kill cứng Redis giữa contention
scenario ?= roll
k8s-chaos: k8s-loadtest-image
	bash deploy/k8s/test/chaos.sh $(scenario) $(deploys)
