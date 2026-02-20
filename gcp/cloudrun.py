# import subprocess

# def deploy_faker_service(project_id, region, service_name, topic):
#     command = [
#         "gcloud", "run", "deploy", service_name,
#         "--image=gcr.io/{}/faker-producer".format(project_id),
#         "--platform=managed",
#         "--region", region,
#         "--set-env-vars", f"PUBSUB_TOPIC={topic}"
#     ]
#     subprocess.run(command)
