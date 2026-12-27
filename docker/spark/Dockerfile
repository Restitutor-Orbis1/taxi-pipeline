# Spark with the Delta Lake and S3 connectors. Every JAR is pinned by checksum.
# They are added straight to the image: a separate stage would store 700 MB twice.
FROM apache/spark:4.3.0-scala2.13-java17-python3-ubuntu
ADD --chmod=644 --checksum=sha256:db4b55f24ad1b4e70f17eb1717a4de76a8dadc5a27d764be7c44ff67b2c1c677 https://repo1.maven.org/maven2/software/amazon/awssdk/bundle/2.35.4/bundle-2.35.4.jar /opt/spark/jars/
ADD --chmod=644 --checksum=sha256:66bd9eefb938b1a1657487324b63c13df2d8b17164a1dd24e0ef37b905bc5baa https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.5.0/hadoop-aws-3.5.0.jar /opt/spark/jars/
ADD --chmod=644 --checksum=sha256:4959a9747cbb479c73c3ffbcd479bee5b014f8b2880994585a8693fb9d24675e https://repo1.maven.org/maven2/software/amazon/s3/analyticsaccelerator/analyticsaccelerator-s3/1.3.1/analyticsaccelerator-s3-1.3.1.jar /opt/spark/jars/
ADD --chmod=644 --checksum=sha256:2b764b00df8992ed9443aa7bd2a22c8de3ac09678ffa5b64875fa5f7fbbe8f14 https://repo1.maven.org/maven2/io/delta/delta-spark_4.3_2.13/4.5.0/delta-spark_4.3_2.13-4.5.0.jar /opt/spark/jars/
ADD --chmod=644 --checksum=sha256:995fb0ddb2b4bcbde287abe5094d75fb460df5b3e343e2a7bb2accd6b838a25e https://repo1.maven.org/maven2/io/delta/delta-storage/4.5.0/delta-storage-4.5.0.jar /opt/spark/jars/
ADD --chmod=644 --checksum=sha256:d691474c217718b14bcfcbd9c9dea93fea5f42dff8b660db9a523dcff5c9488f https://repo1.maven.org/maven2/io/delta/delta-kernel-api/4.5.0/delta-kernel-api-4.5.0.jar /opt/spark/jars/
ADD --chmod=644 --checksum=sha256:bce0b1bd18f23084608814d0ad899abc1d8665a31e878796d12339a486c05514 https://repo1.maven.org/maven2/io/delta/delta-kernel-defaults/4.5.0/delta-kernel-defaults-4.5.0.jar /opt/spark/jars/
ADD --chmod=644 --checksum=sha256:0ac854e2f09da48419b2852c56cd850fa70d8776fd45693b8174a95eb79f8044 https://repo1.maven.org/maven2/io/delta/delta-kernel-unitycatalog/4.5.0/delta-kernel-unitycatalog-4.5.0.jar /opt/spark/jars/
COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf
