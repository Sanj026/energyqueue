#!/usr/bin/env bash
# Run from the repository root with the energyqueue CLI profile.
set -euo pipefail
umask 077
export AWS_REGION=us-east-1 AWS_PAGER=""
if [[ ${GITHUB_ACTIONS:-} == true ]]; then
  [[ ${GITHUB_EVENT_NAME:-} == workflow_dispatch && ${GITHUB_REF:-} == refs/heads/main &&
     ${GITHUB_RUN_ATTEMPT:-} == 1 && ${EQ_CONFIRMED:-} == true ]] || {
    echo "Refusing AWS deployment outside a confirmed manual run on main." >&2
    exit 1
  }
  : "${AWS_SESSION_TOKEN:?Temporary role credentials required}"
  unset AWS_PROFILE
else
  export AWS_PROFILE=energyqueue
  credentials=$(aws configure export-credentials --format env)
  eval "$credentials"
  unset AWS_PROFILE credentials
fi
[[ $(aws freetier get-account-plan-state --query "accountPlanType == 'FREE' && accountPlanStatus == 'ACTIVE'" --output text) == True ]]
[[ $(aws ec2 describe-instance-types --instance-types t4g.small --query 'InstanceTypes[0].FreeTierEligible' --output text) == True ]]
dir=$(mktemp -d)
echo "Recovery directory: $dir"
cp deploy/aws/main.tf deploy/aws/.terraform.lock.hcl "$dir/"
tf() { terraform -chdir="$dir" "$@"; }
tf init -input=false -lockfile=readonly
ssh-keygen -q -t ed25519 -N '' -f "$dir/key"
export TF_VAR_public_key="$(cat "$dir/key.pub")"
export TF_VAR_client_ip="$(curl -4 --max-time 10 -fsS https://checkip.amazonaws.com)"
for image in eq-local-python:dev eq-local-go:dev redis:7-alpine; do
  [[ $(docker image inspect "$image" --format '{{.Architecture}}') == arm64 ]]
done
docker save eq-local-python:dev eq-local-go:dev redis:7-alpine | gzip >"$dir/images.gz"
tf plan -input=false -out=run.tfplan
cleanup() {
  if tf destroy -input=false -auto-approve; then
    rm -f "$dir/key" "$dir/images.gz"
  else
    echo "Cleanup failed. Check EC2 and retry Terraform destroy in $dir" >&2
    exit 1
  fi
}
trap cleanup EXIT
trap 'exit 130' INT TERM
tf apply -input=false run.tfplan
ip=$(tf output -raw ip)
id=$(tf output -raw id)
verified=false
for i in {1..36}; do
  sleep 5
  ssh-keyscan -T 3 -t ed25519 "$ip" >"$dir/hosts" 2>/dev/null || continue
  fingerprint=$(ssh-keygen -lf "$dir/hosts" | awk '{print $2}')
  if [[ "$fingerprint" == SHA256:* ]] && aws ec2 get-console-output --instance-id "$id" --latest --query Output --output text | grep -F "$fingerprint" >/dev/null; then
    verified=true
    break
  fi
done
[[ $verified == true ]]
remote() {
  ssh -i "$dir/key" -o IdentitiesOnly=yes -o BatchMode=yes -o ConnectTimeout=10 -o ServerAliveInterval=10 -o StrictHostKeyChecking=yes -o UserKnownHostsFile="$dir/hosts" "ec2-user@$ip" "$@"
}
remote 'timeout 300 cloud-init status --wait && sudo docker load' <"$dir/images.gz"
COPYFILE_DISABLE=1 tar cf - deploy/aws/bench.sh benchmarks/{__init__,cluster,autoscale,aws_trial}.py | remote 'tar xf -'
remote 'sudo timeout 480 bash deploy/aws/bench.sh' | tee "$dir/results.csv"
[[ $(wc -l < "$dir/results.csv") -eq 10 ]]
cp "$dir/results.csv" benchmarks/ec2-results.csv
