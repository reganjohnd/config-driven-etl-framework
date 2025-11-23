cd /home/ubuntu/ && ./sync_repos.sh etl

# Navigate to the categorisation repository directory
cd /home/ubuntu/etl

# Ensure we're on the master branch and pull the latest changes
git checkout main
git pull origin main

# Run the ETL process
cd /home/ubuntu/etl/src/main && python3 run_etl.py