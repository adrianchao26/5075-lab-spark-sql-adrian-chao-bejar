FROM bde2020/hadoop-namenode:2.0.0-hadoop3.2.1-java8

USER root

# 1. Redirigir repositorios obsoletos al archivo histórico e instalar dependencias
RUN sed -i 's/deb.debian.org/archive.debian.org/g' /etc/apt/sources.list && \
    sed -i 's/security.debian.org/archive.debian.org/g' /etc/apt/sources.list && \
    sed -i '/-updates/d' /etc/apt/sources.list && \
    apt-get update -o Acquire::Check-Valid-Until=false && \
    apt-get install -y wget nano

# 2. Descargar e instalar Sqoop
RUN wget https://archive.apache.org/dist/sqoop/1.4.7/sqoop-1.4.7.bin__hadoop-2.6.0.tar.gz -P /opt/ && \
    tar -xzf /opt/sqoop-1.4.7.bin__hadoop-2.6.0.tar.gz -C /opt/ && \
    rm /opt/sqoop-1.4.7.bin__hadoop-2.6.0.tar.gz

# 3. Descargar el driver de MySQL para Sqoop
RUN wget https://repo1.maven.org/maven2/mysql/mysql-connector-java/8.0.28/mysql-connector-java-8.0.28.jar -P /opt/sqoop-1.4.7.bin__hadoop-2.6.0/lib/

# 4. Descargar e instalar Flume
RUN wget https://archive.apache.org/dist/flume/1.9.0/apache-flume-1.9.0-bin.tar.gz -P /opt/ && \
    tar -xzf /opt/apache-flume-1.9.0-bin.tar.gz -C /opt/ && \
    rm /opt/apache-flume-1.9.0-bin.tar.gz

# 5. Configurar las variables de entorno de forma persistente
ENV SQOOP_HOME=/opt/sqoop-1.4.7.bin__hadoop-2.6.0
ENV FLUME_HOME=/opt/apache-flume-1.9.0-bin
ENV PATH=$PATH:$SQOOP_HOME/bin:$FLUME_HOME/bin  