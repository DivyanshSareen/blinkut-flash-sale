#!/bin/sh
# Seeds one store with flash products through eval setup, and saves each product's users
# and tokens to users-<store>-p<n>.json for the load test to read.
# Usage: sh seed.sh <base url> <store id> <products> <stock per product> <users per product>
set -e
BASE=$1 STORE=$2 PRODUCTS=$3 STOCK=$4 USERS=$5
i=0
while [ "$i" -lt "$PRODUCTS" ]; do
  curl -fsS --max-time 120 -X POST "$BASE/api/eval/setup" -H 'content-type: application/json' \
    -d "{\"store_id\":\"$STORE\",\"product_id\":\"p$i\",\"stock\":$STOCK,\"users\":$USERS}" \
    > "users-$STORE-p$i.json"
  echo "seeded $STORE p$i: $STOCK units, $USERS users"
  i=$((i + 1))
done
