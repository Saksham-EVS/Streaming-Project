# from google.cloud import bigquery

# def create_dataset(project_id, dataset_name):
#     client = bigquery.Client(project=project_id)
#     dataset_id = f"{project_id}.{dataset_name}"
#     dataset = bigquery.Dataset(dataset_id)
#     client.create_dataset(dataset, exists_ok=True)
#     return dataset_id
