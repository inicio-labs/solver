#!/usr/bin/env bash
# Deploy a quote-api build without a gap (docs/quote-host.md, Deploy).
#
#   deploy.sh <path to quote-api binary>
#
# The slot that serves is the one the load balancer's target group holds (not
# a file: a deploy that died half way cannot mislead the next one). The build
# goes into the other slot, which is started and enabled, and must sync the
# solver's feed and answer /readyz; then the load balancer moves to it, the old
# slot drains, and it is stopped and disabled (so a reboot starts only the
# serving slot). The old slot keeps its binary: running this script with that
# binary again is the rollback. If anything fails before the load balancer
# moved, the new slot is stopped, disabled and deregistered again.
#
# A target counts as in service when it is healthy, or unused: the target
# group is not on a listener yet (the first deploys, before the cutover moves
# traffic; docs/quote-host-cutover.md).
#
# Needs: QUOTE_TARGET_GROUP_ARN (an ALB target group of target type `instance`),
# the AWS CLI with elasticloadbalancing:RegisterTargets, DeregisterTargets and
# DescribeTargetHealth on the instance's role (and a route to that API: a VPC
# endpoint), and root (systemctl, /opt/quote-api).
set -euo pipefail

binary=${1:?usage: deploy.sh <quote-api binary>}
target_group=${QUOTE_TARGET_GROUP_ARN:?set QUOTE_TARGET_GROUP_ARN}

# One deploy at a time.
exec 9>/run/quote-api-deploy.lock
flock -n 9 || { echo "another deploy is running" >&2; exit 1; }

declare -A api_port=([blue]=8080 [green]=8081)
declare -A metrics_port=([blue]=9100 [green]=9101)

imds() {
  local token
  token=$(curl -fsS --max-time 5 -X PUT http://169.254.169.254/latest/api/token -H 'X-aws-ec2-metadata-token-ttl-seconds: 60')
  curl -fsS --max-time 5 -H "X-aws-ec2-metadata-token: $token" "http://169.254.169.254/latest/meta-data/$1"
}
instance=$(imds instance-id)
export AWS_REGION=${AWS_REGION:-$(imds placement/region)}

# This instance's ports registered in the target group (any state but draining).
registered=$(aws elbv2 describe-target-health --target-group-arn "$target_group" \
  --query "TargetHealthDescriptions[?Target.Id=='$instance' && TargetHealth.State!='draining'].Target.Port" \
  --output text)
active=
for slot in blue green; do
  if grep -qw "${api_port[$slot]}" <<<"$registered"; then
    if [[ -n $active ]]; then
      echo "both slots are registered ($registered); finish or undo the last deploy by hand" >&2
      exit 1
    fi
    active=$slot
  fi
done
case $active in
  blue) next=green ;;
  green) next=blue ;;
  # The first deploy: nothing serves yet.
  "") active=green; next=blue ;;
esac
echo "serving: ${active}; deploying into $next"

# Until the old slot's target is deregistered, a failure undoes the new slot.
moved=false
undo() {
  if [[ $moved == false ]]; then
    echo "deploy failed: stopping $next; $active keeps serving" >&2
    aws elbv2 deregister-targets --target-group-arn "$target_group" \
      --targets "Id=$instance,Port=${api_port[$next]}" >/dev/null 2>&1 || true
    systemctl disable --now "quote-api@$next" || true
  fi
}
trap undo EXIT

install -d -m 0755 "/opt/quote-api/$next"
install -m 0755 "$binary" "/opt/quote-api/$next/quote-api.new"
mv -f "/opt/quote-api/$next/quote-api.new" "/opt/quote-api/$next/quote-api"
systemctl enable "quote-api@$next"
systemctl restart "quote-api@$next"

# Synced and ready: the copy is checked and recent, the public port answers,
# and, on a slot that takes wallet orders, the solver's order link is up
# (docs/wallet-orders.md): without it every order would answer 503. A slot
# takes wallet orders when its metrics page shows quote_order_link_linked
# (the host's own answer, not a reading of its config file). `why` names the
# check that failed last.
why="the metrics page did not answer"
synced() {
  local page
  if ! page=$(curl -fsS --max-time 5 "http://127.0.0.1:${metrics_port[$next]}/metrics"); then
    why="the metrics page did not answer"
    return 1
  fi
  if ! grep -qx 'quote_feed_phase 2' <<<"$page"; then
    why="the book copy is not synced (quote_feed_phase is not 2)"
    return 1
  fi
  if grep -q '^quote_order_link_linked ' <<<"$page" && ! grep -qx 'quote_order_link_linked 1' <<<"$page"; then
    why="wallet orders are on but the solver's order link is not up (quote_order_link_linked is not 1)"
    return 1
  fi
  if ! curl -fsS --max-time 5 -o /dev/null "http://127.0.0.1:${api_port[$next]}/readyz"; then
    why="/readyz did not answer 200"
    return 1
  fi
}
deadline=$((SECONDS + 120))
until synced; do
  if (( SECONDS > deadline )); then
    echo "$next was not ready within 120 s: $why" >&2
    exit 1
  fi
  sleep 1
done
echo "$next synced"

aws elbv2 register-targets --target-group-arn "$target_group" --targets "Id=$instance,Port=${api_port[$next]}"
# Healthy, or unused (no listener uses the group yet): within 10 minutes.
deadline=$((SECONDS + 600))
while :; do
  state=$(aws elbv2 describe-target-health --target-group-arn "$target_group" \
    --targets "Id=$instance,Port=${api_port[$next]}" \
    --query 'TargetHealthDescriptions[0].TargetHealth.State' --output text)
  [[ $state == healthy || $state == unused ]] && break
  if (( SECONDS > deadline )); then
    echo "$next's target is $state after 10 minutes" >&2
    exit 1
  fi
  sleep 5
done
echo "$next's target is $state"
moved=true
aws elbv2 deregister-targets --target-group-arn "$target_group" --targets "Id=$instance,Port=${api_port[$active]}"
aws elbv2 wait target-deregistered --target-group-arn "$target_group" --targets "Id=$instance,Port=${api_port[$active]}"

systemctl disable --now "quote-api@$active"
echo "serving from $next; $active stopped and disabled (its binary stays for a rollback)"
