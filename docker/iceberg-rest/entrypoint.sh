#!/bin/sh
# Custom entrypoint that converts CATALOG_* env vars to JVM -D properties
# with correct naming for Iceberg S3FileIO
# S3FileIO needs: s3.endpoint, s3.access-key-id, s3.secret-access-key, s3.path-style-access

JAVA_PROPS=""

for var in $(env | grep "^CATALOG_" | sed 's/=.*//' | sort); do
    # Remove CATALOG_ prefix
    key="${var#CATALOG_}"
    # Get the value
    val=$(eval echo "\$$var")

    # Handle specific properties that need correct naming for S3FileIO
    case "$key" in
        S3__ENDPOINT)
            JAVA_PROPS="$JAVA_PROPS -Dcatalog.s3.endpoint=$val"
            ;;
        S3__ACCESS__KEY__ID)
            JAVA_PROPS="$JAVA_PROPS -Dcatalog.s3.access-key-id=$val"
            ;;
        S3__SECRET__ACCESS__KEY)
            JAVA_PROPS="$JAVA_PROPS -Dcatalog.s3.secret-access-key=$val"
            ;;
        S3__PATH__STYLE__ACCESS)
            JAVA_PROPS="$JAVA_PROPS -Dcatalog.s3.path-style-access=$val"
            ;;
        IO__IMPL)
            JAVA_PROPS="$JAVA_PROPS -Dcatalog.io-impl=$val"
            ;;
        CATALOG__IMPL)
            JAVA_PROPS="$JAVA_PROPS -Dcatalog.catalog-impl=$val"
            ;;
        JDBC__USER)
            JAVA_PROPS="$JAVA_PROPS -Dcatalog.jdbc.user=$val"
            ;;
        JDBC__PASSWORD)
            JAVA_PROPS="$JAVA_PROPS -Dcatalog.jdbc.password=$val"
            ;;
        URI)
            JAVA_PROPS="$JAVA_PROPS -Dcatalog.uri=$val"
            ;;
        WAREHOUSE)
            JAVA_PROPS="$JAVA_PROPS -Dcatalog.warehouse=$val"
            ;;
        *)
            # Generic conversion for other properties
            propname=$(echo "$key" | sed 's/__/\./g; s/_/-/g' | tr '[:upper:]' '[:lower:]')
            JAVA_PROPS="$JAVA_PROPS -Dcatalog.$propname=$val"
            ;;
    esac
done

echo "Starting with JVM properties: $JAVA_PROPS"
exec java $JAVA_PROPS -jar /usr/lib/iceberg-rest/iceberg-rest-image-all.jar
