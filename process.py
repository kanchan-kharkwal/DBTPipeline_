import subprocess
import os

class DbtWorker:
    def __init__(self, project_dir: str, dbt_command: str):
        """
        Initialize the DbtWorker with the project directory and dbt command.
        :param project_dir: The directory where your dbt project is located.
        :param dbt_command: The dbt command to run (e.g., "dbt run", "dbt snapshot").
        """
        self.project_dir = project_dir
        self.dbt_command = dbt_command
        self.dbt_env = os.environ.copy()  # Create a copy of environment variables

    def run_dbt_command(self):
        """
        Run the dbt command in the specified project directory.
        """
        try:
            # Change to the dbt project directory
            os.chdir(self.project_dir)

            # Run the dbt command using subprocess
            result = subprocess.run(self.dbt_command, shell=True, check=True, text=True, capture_output=True)

            # Capture the output
            print(f"STDOUT: {result.stdout}")
            print(f"STDERR: {result.stderr}")

        except subprocess.CalledProcessError as e:
            print(f"Error while running dbt command: {e}")
            print(f"Error details: {e.stderr}")
        except Exception as e:
            print(f"Unexpected error: {e}")


# Example Usage
if __name__ == "__main__":
    dbt_project_directory = "C:/Users/User/.dbt/DBTPipelinePOC/dbt_core_1"  # Replace with your dbt project directory
    dbt_command = "dbt run"  # Example command: "dbt run", "dbt snapshot", "dbt test", etc.

    # Initialize the worker
    worker = DbtWorker(dbt_project_directory, dbt_command)

    # Run the dbt command
    worker.run_dbt_command()
