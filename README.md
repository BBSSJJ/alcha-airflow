## Airflow on EKS (test setup)

이 리포지터리의 DAG를 빠르게 EKS에서 검증할 수 있도록 Kubernetes 매니페스트와 Helm values를 추가했습니다.  
모든 스토리지는 `emptyDir` 기반이라 파드 재시작 시 데이터가 초기화됩니다. 동작이 확인되면 PVC/EBS/RDS 등으로 교체하세요.

### 0. 사전 요구 사항

- 이미 구성된 EKS 클러스터(t3.large × 2 정도면 충분)와 `kubectl`, `helm` CLI
- 네임스페이스 `airflow` (없다면 `kubectl create namespace airflow`)
- `kubectl` 컨텍스트가 해당 클러스터를 가리키는지 확인

### 1. 시크릿 준비

`k8s/secrets.yaml` 파일 안에는 Airflow가 요구하는 세 가지 Secret 템플릿이 들어 있습니다.  
배포 전 아래 두 값을 반드시 수정하세요.

- `airflow-secrets.stringData.fernet-key` → `python - <<'PY'; from cryptography.fernet import Fernet; print(Fernet.generate_key().decode()); PY` 로 생성한 값으로 치환
- `airflow-webserver-secret-key.stringData.webserver-secret-key` → `openssl rand -hex 16` 등으로 랜덤 값 입력

수정 후 다음 명령으로 한 번에 적용합니다.

```bash
kubectl apply -f k8s/secrets.yaml

# Postgres 계정 (StatefulSet이 참고)
kubectl create secret generic airflow-postgres-auth \
  --from-literal=username=airflow \
  --from-literal=password=1234 \
  -n airflow

# (선택) git private repo 사용 시 credentials
# kubectl create secret generic git-credentials \
#   --from-literal=username=... \
#   --from-literal=password=... \
#   -n airflow
```

### 2. Postgres 배포

`k8s/postgres-statefulset.yaml`에는 Headless Service + StatefulSet이 정의되어 있습니다. `emptyDir`를 사용하므로 파드 재시작 시 데이터가 사라지는 점에 유의하세요.

```bash
kubectl apply -f k8s/postgres-statefulset.yaml
# 상태 확인
kubectl get pods -n airflow -l app=airflow-postgres
```

### 3. Helm 차트 설치 및 롤링 업그레이드

Apache Airflow 공식 차트를 사용합니다.

```bash
helm repo add apache-airflow https://airflow.apache.org
helm repo update

# 필요 시 dags.gitSync.repo 등을 k8s/airflow-values.yaml에서 수정
helm upgrade --install airflow apache-airflow/airflow \
  --namespace airflow \
  --values k8s/airflow-values.yaml

# 구 버전 파드가 남아 있다면 삭제하여 2.9.1 이미지로 재생성
kubectl delete pod -n airflow -l component=scheduler
kubectl delete pod -n airflow -l component=triggerer
kubectl delete pod -n airflow -l component=webserver
```

설치 후 상태 확인:

```bash
kubectl get pods -n airflow
kubectl logs deployment/airflow-webserver -n airflow
```

웹서버 서비스는 `LoadBalancer` 타입으로 노출되어 있으므로, `kubectl get svc -n airflow airflow-webserver`로 외부 DNS를 받아 접속할 수 있습니다. 기본 계정은 `admin`/`1234` 입니다 (`airflow-values.yaml`에서 수정 가능).

### 4. DAG 동작 테스트

```bash
kubectl exec deployment/airflow-scheduler -n airflow -- \
  airflow dags trigger daily_vehicle_score_pipeline
kubectl logs -n airflow -f deployment/airflow-scheduler
```

### 5. 정리

테스트가 끝나면 다음 명령으로 리소스를 제거할 수 있습니다.

```bash
helm uninstall airflow -n airflow
kubectl delete -f k8s/postgres-statefulset.yaml
kubectl delete secret airflow-postgres-auth airflow-secrets -n airflow
```

### 참고 및 트러블슈팅

- 실제 운영에서는 Postgres/Redis를 RDS나 제공형 서비스로 옮기고, `k8s/airflow-values.yaml`에서 PVC를 활성화하세요.
- `dags.gitSync` 설정은 현재 공개 GitHub repo를 가정합니다. 비공개 저장소라면 `git-credentials` 시크릿을 생성하고 `k8s/airflow-values.yaml`에 `credentialsSecret`을 지정하세요.
- Airflow 2.9.1 이미지만 사용하도록 `k8s/airflow-values.yaml` 최상단의 `airflowVersion`, `defaultAirflowTag`, `images.airflow.tag` 값을 동일하게 유지하세요. 이전 파드가 남으면 `kubectl delete pod -n airflow -l component=<...>` 으로 삭제하여 새 이미지로 재생성합니다.
- 특정 노드에서 `error setting cgroup config for procHooks process` 등 런타임 오류가 반복되면, 해당 노드만 cordon/drain 한 뒤 파드를 삭제해 다른 노드로 재스케줄 하세요.
