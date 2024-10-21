#!/bin/bash

set -x

set -e

npm run build

DATE=`date +%Y-%m-%d`

HASH=`git rev-parse --short HEAD`

VERSION=momo-discovery-$DATE-$HASH.zip
VERSION_WORKER=momo-discovery-worker-$DATE-$HASH.zip
BRANCH=`git rev-parse --abbrev-ref HEAD`

if [ "$BRANCH" == "prod" ]; then
  APPLICATION_ENVIRONMENT="momo-datadiscovery-prod"
  APPLICATION_ENVIRONMENT_WORKER_1="momo-discovery-prod-worker-1"
  APPLICATION_ENVIRONMENT_WORKER_2="momo-discovery-prod-worker-2"
  APPLICATION_ENVIRONMENT_WORKER_3="momo-discovery-prod-worker-3"
  APPLICATION_ENVIRONMENT_WORKER_4="momo-discovery-prod-worker-4"
else
  APPLICATION_ENVIRONMENT="momo-datadiscovery-beta"
  APPLICATION_ENVIRONMENT_WORKER_1="momo-discovery-beta-worker-1"
  APPLICATION_ENVIRONMENT_WORKER_2="momo-discovery-beta-worker-2"
  APPLICATION_ENVIRONMENT_WORKER_3="momo-discovery-beta-worker-3"
  APPLICATION_ENVIRONMENT_WORKER_4="momo-discovery-beta-worker-4"
fi

PROFILE="momo"

REGION="us-east-1"

BUCKET_NAME="momo-web-deployments"

# if [ "$1" = "prod" ]; then
#   APPLICATION_ENVIRONMENT="production"
# fi

# zip -9 -r --exclude=*.git* --exclude=*.ts* --exclude=*.DS_Store* ${VERSION} ./* .ebextensions
mv .ebextensions-master .ebextensions
zip -9 -r --exclude=*.git* --exclude=*.ts* --exclude=*.DS_Store* --exclude=*node_modules* ${VERSION} ./* .ebextensions .platform .npmrc

rm -Rf .ebextensions
mv .ebextensions-worker .ebextensions
zip -9 -r --exclude=*.git* --exclude=*.ts* --exclude=*.DS_Store* --exclude=*node_modules* ${VERSION_WORKER} ./* .ebextensions .platform .npmrc

echo "Uploading Master artifact to S3"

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

  echo "Master Deployed!"


######################################
##### WORKER INSTANCES DEPLOYMENT ####
######################################

# echo "Uploading Worker artifact to S3"

# aws s3 mv ${VERSION_WORKER} s3://${BUCKET_NAME}/${VERSION_WORKER} \
#   --region ${REGION}


# echo "Creating application version"

# aws elasticbeanstalk create-application-version \
#   --application-name momo-discovery-zone \
#   --version-label ${VERSION_WORKER} \
#   --source-bundle S3Bucket=${BUCKET_NAME},S3Key=${VERSION_WORKER} \
#   --region ${REGION}

# sleep 10

# # WORKER 1 Deployment
# aws elasticbeanstalk update-environment \
#   --environment-name ${APPLICATION_ENVIRONMENT_WORKER_1} \
#   --version-label ${VERSION_WORKER} \
#   --region ${REGION}

# while aws elasticbeanstalk describe-environments --environment-names ${APPLICATION_ENVIRONMENT_WORKER_1} --region ${REGION} | grep '"Status": "Updating"'; do
#   echo "Waiting for update"
#   sleep 5
# done

# aws elasticbeanstalk describe-environments \
#   --environment-names ${APPLICATION_ENVIRONMENT_WORKER_1} \
#   --region ${REGION} | grep '"Status": "Ready"'

#   echo "Worker 1 Deployed!"

# # WORKER 2 Deployment
# aws elasticbeanstalk update-environment \
#   --environment-name ${APPLICATION_ENVIRONMENT_WORKER_2} \
#   --version-label ${VERSION_WORKER} \
#   --region ${REGION}

# while aws elasticbeanstalk describe-environments --environment-names ${APPLICATION_ENVIRONMENT_WORKER_2} --region ${REGION} | grep '"Status": "Updating"'; do
#   echo "Waiting for update"
#   sleep 5
# done

# aws elasticbeanstalk describe-environments \
#   --environment-names ${APPLICATION_ENVIRONMENT_WORKER_2} \
#   --region ${REGION} | grep '"Status": "Ready"'

#   echo "Worker 2 Deployed!"

# # WORKER 3 Deployment
# aws elasticbeanstalk update-environment \
#   --environment-name ${APPLICATION_ENVIRONMENT_WORKER_3} \
#   --version-label ${VERSION_WORKER} \
#   --region ${REGION}

# while aws elasticbeanstalk describe-environments --environment-names ${APPLICATION_ENVIRONMENT_WORKER_3} --region ${REGION} | grep '"Status": "Updating"'; do
#   echo "Waiting for update"
#   sleep 5
# done

# aws elasticbeanstalk describe-environments \
#   --environment-names ${APPLICATION_ENVIRONMENT_WORKER_3} \
#   --region ${REGION} | grep '"Status": "Ready"'

#   echo "Worker 3 Deployed!"

# # WORKER 4 Deployment
# aws elasticbeanstalk update-environment \
#   --environment-name ${APPLICATION_ENVIRONMENT_WORKER_4} \
#   --version-label ${VERSION_WORKER} \
#   --region ${REGION}

# while aws elasticbeanstalk describe-environments --environment-names ${APPLICATION_ENVIRONMENT_WORKER_4} --region ${REGION} | grep '"Status": "Updating"'; do
#   echo "Waiting for update"
#   sleep 5
# done

# aws elasticbeanstalk describe-environments \
#   --environment-names ${APPLICATION_ENVIRONMENT_WORKER_4} \
#   --region ${REGION} | grep '"Status": "Ready"'

#   echo "Worker 4 Deployed!"
