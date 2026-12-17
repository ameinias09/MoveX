FROM public.ecr.aws/glue/aws-glue-libs:6.0

# Install PostgreSQL Python driver
RUN /usr/bin/python3.13 -m pip install --no-cache-dir psycopg2-binary

WORKDIR /home/hadoop/workspace

ENV PYTHONPATH=/home/hadoop/workspace/src

ENTRYPOINT ["/usr/bin/python3.13"]