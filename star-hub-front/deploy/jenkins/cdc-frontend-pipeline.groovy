// CDC 前端测试与生产发布流水线。
// Jenkins 任务 Definition 选 Pipeline script，把本文件全文粘贴进脚本框。
pipeline {
    agent {
        label 'dev'
    }

    options {
        disableConcurrentBuilds()
        buildDiscarder(logRotator(numToKeepStr: '30'))
        timeout(time: 30, unit: 'MINUTES')
        timestamps()
    }

    environment {
        ACR_REGISTRY = 'lute-registry.cn-shenzhen.cr.aliyuncs.com'
        ACR_NAMESPACE = 'rootdata'
        IMAGE_NAME = 'rootdata-cdc-frontend'

        BASTION_HOST = '192.168.204.115'
        K8S_DEPLOY_DIR = '/data/rootdata/cdc-frontend'

        VITE_BASE_PATH = '/cdc/'
        VITE_API_BASE = '/cdc-api'
        DOCKER_BUILDKIT = '1'
    }

    parameters {
        gitParameter(
            name: 'BRANCH',
            type: 'PT_BRANCH',
            branchFilter: 'origin/(.*)',
            defaultValue: 'master',
            description: '选择构建分支'
        )
        choice(
            name: 'TARGET_ENV',
            choices: ['test', 'prod'],
            description: '目标部署环境'
        )
    }

    stages {
        stage('拉取代码') {
            steps {
                sh '''#!/usr/bin/env bash
                    set -euo pipefail
                    if [ -d .git ]; then
                        git for-each-ref --format='%(refname)' refs/remotes/origin | while read -r ref; do
                            git update-ref -d "$ref" || true
                        done
                        rm -rf .git/refs/remotes/origin
                    fi
                '''

                checkout([
                    $class: 'GitSCM',
                    branches: [[name: "origin/${params.BRANCH}"]],
                    userRemoteConfigs: [[
                        url: 'https://codeup.aliyun.com/641a7e9f08203590adcc74a5/CDC.git',
                        credentialsId: 'codeup'
                    ]],
                    extensions: [
                        [$class: 'CleanBeforeCheckout'],
                        [$class: 'PruneStaleBranch']
                    ]
                ])

                script {
                    env.HEAD_SHA = sh(script: 'git rev-parse HEAD', returnStdout: true).trim()
                    env.SHORT_SHA = env.HEAD_SHA.take(8)
                }
            }
        }

        stage('准备发布参数') {
            steps {
                script {
                    def branchName = params.BRANCH.replaceAll('origin/', '').replaceAll('/', '-')
                    env.NAMESPACE = params.TARGET_ENV == 'prod' ? 'rootdata-prod' : 'rootdata-test'
                    env.HOST = params.TARGET_ENV == 'prod' ? 'rootdata.luteos.com' : 'rootdata.luteos.site'
                    env.REPLICAS = params.TARGET_ENV == 'prod' ? '2' : '1'
                    env.BUILD_ENV = params.TARGET_ENV
                    env.CDC_API_UPSTREAM = params.TARGET_ENV == 'prod'
                        ? 'https://bigdatacdc-manager-cn.luteos.com'
                        : 'http://8.138.230.248:8080'
                    env.CDC_API_HOST = params.TARGET_ENV == 'prod'
                        ? 'bigdatacdc-manager-cn.luteos.com'
                        : '8.138.230.248'
                    env.IMAGE_TAG = "${params.TARGET_ENV}-${branchName}-${env.BUILD_NUMBER}-${env.SHORT_SHA}"
                    env.IMAGE_FULL = "${ACR_REGISTRY}/${ACR_NAMESPACE}/${IMAGE_NAME}:${env.IMAGE_TAG}"

                    currentBuild.description = "${params.TARGET_ENV} ${branchName} ${env.SHORT_SHA}"
                    echo "发布镜像: ${env.IMAGE_FULL} → https://${env.HOST}${VITE_BASE_PATH}"
                }
            }
        }

        stage('构建镜像') {
            steps {
                sh '''#!/usr/bin/env bash
                    set -euo pipefail
                    docker build --pull \
                        --build-arg BUILD_ENV="$BUILD_ENV" \
                        --build-arg VITE_BASE_PATH="$VITE_BASE_PATH" \
                        --build-arg VITE_API_BASE="$VITE_API_BASE" \
                        --build-arg CDC_API_UPSTREAM="$CDC_API_UPSTREAM" \
                        --build-arg CDC_API_HOST="$CDC_API_HOST" \
                        --tag "$IMAGE_FULL" \
                        --file deploy/Dockerfile \
                        .
                '''
            }
        }

        stage('推送镜像') {
            steps {
                withCredentials([usernamePassword(
                    credentialsId: 'ali-harbor',
                    usernameVariable: 'DOCKER_USER',
                    passwordVariable: 'DOCKER_PASS'
                )]) {
                    sh '''#!/usr/bin/env bash
                        set -euo pipefail
                        printf '%s' "$DOCKER_PASS" \
                            | docker login "$ACR_REGISTRY" \
                                --username "$DOCKER_USER" \
                                --password-stdin
                        trap 'docker logout "$ACR_REGISTRY" >/dev/null 2>&1 || true' EXIT
                        docker push "$IMAGE_FULL"
                    '''
                }
            }
        }

        stage('生成部署配置') {
            steps {
                sh '''#!/usr/bin/env bash
                    set -euo pipefail
                    mkdir -p deploy/k8s/generated

                    envsubst '${NAMESPACE} ${REPLICAS} ${IMAGE_FULL} ${IMAGE_TAG}' \
                        < deploy/k8s/frontend-deployment.yml \
                        > "deploy/k8s/generated/frontend-deployment-${TARGET_ENV}.yml"

                    envsubst '${NAMESPACE} ${HOST}' \
                        < deploy/k8s/ingress.yml \
                        > "deploy/k8s/generated/ingress-${TARGET_ENV}.yml"
                '''
            }
        }

        stage('部署到 ACK') {
            steps {
                sshagent(credentials: ['lute-k8s-master']) {
                    sh '''#!/usr/bin/env bash
                        set -euo pipefail
                        remote="root@${BASTION_HOST}"
                        deployment="frontend-deployment-${TARGET_ENV}.yml"
                        ingress="ingress-${TARGET_ENV}.yml"

                        ssh -o StrictHostKeyChecking=no "$remote" "mkdir -p '$K8S_DEPLOY_DIR'"
                        scp -o StrictHostKeyChecking=no \
                            "deploy/k8s/generated/$deployment" \
                            "deploy/k8s/generated/$ingress" \
                            "$remote:$K8S_DEPLOY_DIR/"

                        ssh -o StrictHostKeyChecking=no "$remote" \
                            "kubectl apply -f '$K8S_DEPLOY_DIR/$deployment' && \
                             kubectl apply -f '$K8S_DEPLOY_DIR/$ingress' && \
                             kubectl rollout status deployment/rootdata-cdc-frontend \
                                 -n '$NAMESPACE' --timeout=5m"
                    '''
                }
            }
        }

        stage('验证部署') {
            steps {
                sshagent(credentials: ['lute-k8s-master']) {
                    sh """
                        ssh -o StrictHostKeyChecking=no root@${BASTION_HOST} '
                            set -e

                            kubectl get deployment,pod,service \\
                                -n ${env.NAMESPACE} \\
                                -l app=rootdata-cdc-frontend \\
                                -o wide
                            kubectl get ingress rootdata-cdc \\
                                -n ${env.NAMESPACE} \\
                                -o wide

                            app_status=""
                            for attempt in \$(seq 1 36); do
                                app_status=\$(curl -sS -o /dev/null \\
                                    -w "%{http_code}" \\
                                    --max-time 15 \\
                                    https://${env.HOST}${env.VITE_BASE_PATH} || true)
                                echo "验证应用（\$attempt/36）：status=\$app_status"
                                if [ "\$app_status" = "200" ]; then
                                    break
                                fi
                                sleep 5
                            done

                            if [ "\$app_status" != "200" ]; then
                                echo "CDC 前端未返回 200"
                                exit 1
                            fi

                            api_status=""
                            for attempt in \$(seq 1 12); do
                                api_status=\$(curl -sS -o /dev/null \\
                                    -w "%{http_code}" \\
                                    --max-time 15 \\
                                    https://${env.HOST}/cdc-api/health || true)
                                echo "验证 API 代理（\$attempt/12）：status=\$api_status"
                                if [ "\$api_status" = "200" ]; then
                                    break
                                fi
                                sleep 5
                            done

                            if [ "\$api_status" != "200" ]; then
                                echo "CDC API 代理未返回 200"
                                exit 1
                            fi

                            redirect_status=\$(curl -sS -o /dev/null \\
                                -w "%{http_code}" \\
                                --max-time 15 \\
                                https://${env.HOST}/cdc || true)
                            if [ "\$redirect_status" != "301" ]; then
                                echo "基础路径未返回 301：status=\$redirect_status"
                                exit 1
                            fi
                        '
                    """
                }
            }
        }
    }

    post {
        success {
            echo "部署成功: ${env.IMAGE_FULL} → https://${env.HOST}${VITE_BASE_PATH}"
        }
        failure {
            echo '部署失败；检查镜像构建、推送、rollout 与 Ingress 日志。'
        }
        cleanup {
            script {
                if (env.IMAGE_FULL?.trim()) {
                    sh 'docker image rm "$IMAGE_FULL" >/dev/null 2>&1 || true'
                }
            }
            cleanWs()
        }
    }
}
