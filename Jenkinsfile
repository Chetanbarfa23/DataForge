pipeline {
    agent any

    environment {
        AWS_PROFILE = 'datafrog'
        AWS_DEFAULT_REGION = 'ap-southeast-2'
        ECR_REGISTRY = '868335351942.dkr.ecr.ap-southeast-2.amazonaws.com'
        ECR_REPOSITORY = 'dataforge-airflow'
    }

    stages {

        // Stage 1: Checkout source code from GitHub
        stage('Checkout') {
            steps {
                echo 'Checking out DataForge source code...'
                checkout scm
            }
        }

        // Stage 2: Check installed tools
        stage('Environment Check') {
            steps {
                echo 'Checking Jenkins environment...'

                sh 'python3 --version'
                sh 'git --version'
                sh 'docker --version'
                sh 'aws --version'
            }
        }

        // Stage 3: Create Python virtual environment and install dependencies
        stage('Install Dependencies') {
            steps {
                echo 'Creating Python virtual environment...'

                sh '''
                    python3 -m venv .venv

                    .venv/bin/python -m pip install --upgrade pip

                    .venv/bin/python -m pip install -e ".[dev]"
                '''
            }
        }

        // Stage 4: Run automated tests
        stage('Run Tests') {
            steps {
                echo 'Running DataForge automated tests...'

                sh '''
                    .venv/bin/python -m pytest -v
                '''
            }
        }

        // Stage 5: Verify Docker access
        stage('Docker Environment Check') {
            steps {
                echo 'Checking Docker access...'

                sh 'docker ps'
            }
        }

        // Stage 6: Build DataForge Airflow Docker image
        stage('Build DataForge Docker Image') {
            steps {
                echo 'Building DataForge Airflow Docker image...'

                sh '''
                    docker build \
                        -t dataforge-airflow:${BUILD_NUMBER} \
                        -f docker/airflow/Dockerfile .
                '''
            }
        }

        // Stage 7: Authenticate with Amazon ECR
        stage('ECR Authentication') {
            steps {
                echo 'Authenticating with Amazon ECR...'

                sh '''
                    aws ecr get-login-password \
                        --region "$AWS_DEFAULT_REGION" \
                        --profile "$AWS_PROFILE" |
                    docker login \
                        --username AWS \
                        --password-stdin "$ECR_REGISTRY"
                '''
            }
        }

        // Stage 8: Push Docker image to Amazon ECR
        stage('Push Image to ECR') {
            steps {
                echo 'Pushing DataForge image to Amazon ECR...'

                sh '''
                    docker tag dataforge-airflow:${BUILD_NUMBER} \
                        "$ECR_REGISTRY/$ECR_REPOSITORY:${BUILD_NUMBER}"

                    docker push \
                        "$ECR_REGISTRY/$ECR_REPOSITORY:${BUILD_NUMBER}"
                '''
            }
        }

        // Stage 9: Pipeline success
        stage('Success') {
            steps {
                echo 'DataForge CI/CD pipeline executed successfully!'
            }
        }
    }

    // Post-build actions
    post {

        success {
            echo 'BUILD SUCCESSFUL!'
        }

        failure {
            echo 'BUILD FAILED! Check console logs.'
        }

        always {
            echo 'DataForge pipeline execution completed.'
        }
    }
}