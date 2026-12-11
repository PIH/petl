# Builds an ETL's configuration onto the PETL image. The overrides directory is empty for the full
# image, and holds the digest job files for the digest image.
ARG PETL_BASE_IMAGE
FROM ${PETL_BASE_IMAGE}

COPY datasources /home/petl/configurations/datasources
COPY jobs /home/petl/configurations/jobs
COPY application-docker.yml /home/petl/bin/application.yml
COPY overrides/ /home/petl/configurations/
