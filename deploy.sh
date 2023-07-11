#!/bin/bash

set -x

set -e

npm run build

DATE=`date +%Y-%m-%d`

HASH=`git rev-parse --short HEAD`

VERSION=momo-datasource-$DATE-$HASH.zip
BRANCH=`git rev-parse --abbrev-ref HEAD`

if [ "$BRANCH" == "devenv" ]; then
  APPLICATION_ENVIRONMENT="momoDatasource-dev-env"
else
  APPLICATION_ENVIRONMENT="momo-datasource-beta"
fi

PROFILE="momo"

REGION="us-east-1"

BUCKET_NAME="momo-web-deployments"

# if [ "$1" = "prod" ]; then
#   APPLICATION_ENVIRONMENT="production"
# fi

# zip -9 -r --exclude=*.git* --exclude=*.ts* --exclude=*.DS_Store* ${VERSION} ./* .ebextensions
zip -9 -r --exclude=*.git* --exclude=*.ts* --exclude=*.DS_Store* --exclude=*node_modules* ${VERSION} ./* .ebextensions .platform .npmrc

echo "Uploading artefact to S3"

aws s3 mv ${VERSION} s3://${BUCKET_NAME}/${VERSION} \
  --region ${REGION}


echo "Creating application version"

aws elasticbeanstalk create-application-version \
  --application-name momo-datasource \
  --version-label ${VERSION} \
  --source-bundle S3Bucket=${BUCKET_NAME},S3Key=${VERSION} \
  --region ${REGION}

sleep 10

aws elasticbeanstalk update-environment \
  --environment-name ${APPLICATION_ENVIRONMENT} \
  --version-label ${VERSION} \
  --region ${REGION}

while aws elasticbeanstalk describe-environments --environment-names ${APPLICATION_ENVIRONMENT} --region ${REGION} | grep '"Status": "Updating"'; do
  echo "Waiting for update"
  sleep 5
done

aws elasticbeanstalk describe-environments \
  --environment-names ${APPLICATION_ENVIRONMENT} \
  --region ${REGION} | grep '"Status": "Ready"'

  echo "Deployed!"
# Stable Deploy: momo-datasource-2019-09-18-11a93660f49ca0dc.zip