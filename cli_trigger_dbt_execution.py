 import subprocess
import sys

def trigger_dbt_pipeline(bucket_name, project_name, commands=None):
    # Set the default DBT command to 'run' if no command is provided
    command = ["python", "DBT_execution_pipeline.py",  bucket_name, project_name]
    
    # Append additional DBT commands if provided (like 'dbt run', 'dbt test', etc.)
    if commands:
        command.extend(commands.split())

    # Execute the DBT pipeline script with the arguments
    print(f"Running DBT pipeline for project '{project_name}'...")
    try:
        result = subprocess.run(command, capture_output=True, text=True)
        
        if result.returncode != 0:
            print(f" DBT pipeline failed for project {project_name} with error:")
            print(result.stderr)
        else:
            print(f" DBT pipeline completed successfully for project {project_name}!")
            print(result.stdout)
    
    except Exception as e:
        print(f"Error executing DBT pipeline: {e}")

if __name__ == "__main__":
    if len(sys.argv) < 3:
        print("Usage: python test_dbt_execution.py <S3_BUCKET_NAME> <DBT_PROJECT_NAME> [DBT_COMMANDS]")
        sys.exit(1)

    s3_bucket = sys.argv[1]
    dbt_project_name = sys.argv[2]
    dbt_commands = sys.argv[3] if len(sys.argv) > 3 else None

    trigger_dbt_pipeline(s3_bucket, dbt_project_name, dbt_commands)
