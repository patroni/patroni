import json
import sys

DCS = ['etcd', 'etcd3', 'consul', 'exhibitor', 'kubernetes', 'raft']
POSTGRES = ['9.6', '15', '16', '17', '18', '19']
PYTHON = ['3.8', '3.11', '3.12', '3.13', '3.14']
JOBS_PER_DCS = 3


# consecutive numbers give different jobs until all combinations are covered
def behave_matrix(number):
    for i, dcs in enumerate(DCS):
        for job in range(JOBS_PER_DCS):
            # Python shifts after every round of Postgres versions, otherwise some pairs would never be tested
            shift, step = divmod(number * JOBS_PER_DCS + job, len(POSTGRES))
            yield {'dcs': dcs,
                   'postgres-version': POSTGRES[(i + step) % len(POSTGRES)],
                   'python-version': PYTHON[(i - step + shift) % len(PYTHON)],
                   'psycopg': 'psycopg2' if (job + shift) % 2 else 'psycopg3'}


if __name__ == '__main__':
    print('include=' + json.dumps(list(behave_matrix(int(sys.argv[1])))))
