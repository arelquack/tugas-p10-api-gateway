# Problem on this Codebase

1. Bad code on every services
2. Faulty Kafka configuration
3. Bad service implementation
4. Improper shared modules/libraries sharing
5. No proper healthcheck implementation
6. Bad log orchestration

# Solution

1. Use type-checking libraries and defined data structures (DTO) to prevent inconsistent data
2. Implement healtchecks on every services
3. Create dedicated service for monitoring all services status with the logs (preferably the service has website GUI)
4. Ensure every services handles every exceptions (errors, warning, etc) and if it occurs it is sent to the services at solution 3
5. Make a more consistent Kafka and Zookeeper configuration
6. Fix docker compose and dockerfiles configuration 
