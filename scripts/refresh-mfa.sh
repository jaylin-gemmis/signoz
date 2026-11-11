#!/bin/bash

BASE_PROFILE="${1:-signoz-cluster}"
MFA_PROFILE="${2:-signoz-mfa}"
MFA_ARN="${3:-arn:aws:iam::186048966175:mfa/Jay-iphone}"

read -p "MFA code: " MFA_CODE

OUTPUT=$(aws sts get-session-token \
  --serial-number "$MFA_ARN" \
  --token-code "$MFA_CODE" \
  --profile "$BASE_PROFILE" \
  --output json)

if [ $? -ne 0 ]; then
  echo "Failed to get session token"
  exit 1
fi

AWS_ACCESS_KEY_ID=$(echo "$OUTPUT" | python3 -c "import sys,json; print(json.load(sys.stdin)['Credentials']['AccessKeyId'])")
AWS_SECRET_ACCESS_KEY=$(echo "$OUTPUT" | python3 -c "import sys,json; print(json.load(sys.stdin)['Credentials']['SecretAccessKey'])")
AWS_SESSION_TOKEN=$(echo "$OUTPUT" | python3 -c "import sys,json; print(json.load(sys.stdin)['Credentials']['SessionToken'])")
EXPIRATION=$(echo "$OUTPUT" | python3 -c "import sys,json; print(json.load(sys.stdin)['Credentials']['Expiration'])")

aws configure set aws_access_key_id "$AWS_ACCESS_KEY_ID" --profile "$MFA_PROFILE"
aws configure set aws_secret_access_key "$AWS_SECRET_ACCESS_KEY" --profile "$MFA_PROFILE"
aws configure set aws_session_token "$AWS_SESSION_TOKEN" --profile "$MFA_PROFILE"
aws configure set region ap-southeast-1 --profile "$MFA_PROFILE"

echo "Profile '$MFA_PROFILE' updated. Expires: $EXPIRATION"
