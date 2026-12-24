# Disposable EC2 worker comparison

Run from the root with Terraform 1.13, AWS CLI v2 with browser login,
OpenSSH, Docker, the local ARM64 images from [the lab](local-deployment.md)
and redis:7-alpine. The AWS account needs a working default public VPC in
us-east-1 and EC2 permissions for instance, security group, key pair and
console output operations. Check promotional credit eligibility first.

```sh
terraform -chdir=deploy/aws init
terraform -chdir=deploy/aws test
aws login --profile energyqueue --region us-east-1
# This next command creates billable resources and automatically destroys them.
bash deploy/aws/run.sh
```

A fresh temporary Terraform directory isolates every run. The script uploads
the three Docker images and benchmark files over SSH after checking the host
fingerprint against EC2 console output. Redis has no published port. The
instance schedules shutdown on boot and terminates on shutdown. This is a
fallback, not a spending cap. If interrupted, check the tagged instance,
associated volume, key pair and security group in us-east-1. Retry destroy
from the printed recovery directory with the same profile and input variables
if cleanup failed. Never publish that directory or the state.

Run `bash deploy/aws/bench.sh` for the Docker-only comparison. Each pool gets
three bursts of 100 simulated 50 ms jobs, with 0.5 CPU and 256 MiB per worker.
Throughput uses the last completion relative to submission. The mixed pool
has twice the resources of either single worker. The local baseline is in
[CSV](../benchmarks/ec2-local-baseline.csv). Only a successful cloud run
produces benchmarks/ec2-results.csv.

## EC2 results — 24 December 2026

A fresh run on one ARM64 `t4g.small` in `us-east-1` completed 900
simulated jobs across nine bursts. All submitted IDs matched completion
records once per burst. The ready queue, lease index and dead-letter queue
were empty at each check.

| Pool | Median jobs/s | Median burst p95 (s) |
|---|---:|---:|
| Python | 15.83 | 6.051 |
| Go | 16.33 | 5.867 |
| Python + Go | 28.00 | 3.419 |

[Raw EC2 runs](../benchmarks/ec2-results.csv). The mixed pool had twice the
CPU and memory allowance and delivered 71.5% more throughput than one Go
worker in this run. This does not isolate a benefit from mixing languages.
These are sequential trials of simulated work with Redis on the same host.
No real model was evaluated.

The run created one instance, one temporary key pair and one temporary
security group. Terraform destroyed all three resources before exit, and a
post-run account check found no remaining instance or `eq-bench-*`
security group. AWS billing may update asynchronously, so the free-tier
eligibility check is evidence of eligibility, not a billing guarantee.

## GitHub Actions

Pushes to main and PRs targeting main run [CI](../.github/workflows/ci.yml).
CI has read-only repository access. It runs race-enabled Go tests, Redis
and interoperability tests, a 10,000-job recovery test, Docker trials on
the runner, and Terraform validation with a mock AWS provider.

The separate [AWS workflow](../.github/workflows/aws.yml) requires a new
manual dispatch on main with the confirmation box checked. Re-running a
previous job is blocked. GitHub also permits dispatch through its API.
Restrict repository write access and protect the environment with required
reviewers where available.

Before first use, create a GitHub environment named `aws-benchmark`, restrict
it to main and set the environment variable `AWS_BENCHMARK_ROLE_ARN`. Follow
[GitHub's OIDC setup](https://docs.github.com/en/actions/how-tos/secure-your-work/security-harden-deployments/oidc-in-aws).
Restrict role trust to audience `sts.amazonaws.com` and subject
`repo:Sanj026/energyqueue:environment:aws-benchmark`. Allow only the lab's
EC2 operations described above plus `freetier:GetAccountPlanState`.
Use short-lived role credentials. No permanent AWS keys are needed.

After publishing to the default branch and confirming CI passes, open Actions,
choose Manual AWS benchmark, select Run workflow on main, and confirm credit
use. The ARM64 job checks the free plan and instance eligibility, runs the
benchmark and destroys its resources before publishing the results CSV.
Avoid force-cancelling during deployment. Abrupt runner loss can bypass
cleanup. Check EC2 for the instance tagged Name=energyqueue-disposable-benchmark,
its volume and any eq-bench- security groups or key pairs if interrupted.
The boot timer only works after cloud-init reaches the shutdown command.
