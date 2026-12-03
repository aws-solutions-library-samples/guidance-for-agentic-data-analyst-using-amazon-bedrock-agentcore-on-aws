from aws_cdk import (
    Stack,
    Token,
    RemovalPolicy,
    Duration,
    aws_s3 as s3,
    aws_glue as glue,
    aws_athena as athena,
    aws_lambda as lambda_,
    aws_iam as iam,
    aws_s3_notifications as s3n,
    aws_ssm as ssm
)
from constructs import Construct
from cdk_nag import NagSuppressions
from pathlib import Path

# See: https://github.com/bimnett/cdk-s3-vectors/blob/main/examples/python.py
import cdk_s3_vectors as s3_vectors

from stacks.solution import SOLUTION_USER_AGENT


DEFAULT_EMBEDDER = "nova"

# Amazon Athena, powered by DuckDB (Preview) is available in these Regions only.
# See: https://docs.aws.amazon.com/athena/latest/ug/duckdb-availability.html
DUCKDB_REGIONS = {"us-east-1", "us-east-2", "us-west-2", "eu-west-1", "ap-northeast-1"}
ATHENA_ENGINES = ("duckdb", "v3")
EMBEDDING_DIMENSION = 1024


def construct_vector_db(stack, postfix=""):
    id_postfix = postfix.title()
    name_postfix = f"-{postfix.lower()}" if postfix else ""

    # We use cdk-s3-vectors as high-level CDK construct https://constructs.dev/packages/cdk-s3-vectors/
    # When AWS CloudFormation introduces native support, this construct can be replaced.
    dataset_embeddings = s3_vectors.Bucket(
        stack, "DatasetEmbeddings" + id_postfix,
        vector_bucket_name="dataset-embeddings" + name_postfix,
    )

    dataset_embeddings_index = s3_vectors.Index(
        stack, "DatasetEmbeddingsIndex" + id_postfix,
        vector_bucket_name=dataset_embeddings.vector_bucket_name,
        index_name="dataset-embeddings-index" + name_postfix,
        data_type="float32",
        dimension=EMBEDDING_DIMENSION,
        distance_metric="cosine",
    )
    dataset_embeddings_index.node.add_dependency(dataset_embeddings)

    NagSuppressions.add_resource_suppressions(
        dataset_embeddings.node.find_child("S3VectorsBucketHandler"),
        [
            {"id": "AwsSolutions-IAM4", "reason": "AWS managed policy used by cdk-s3-vectors construct"},
            {"id": "AwsSolutions-IAM5", "reason": "Wildcard permissions required by cdk-s3-vectors construct"},
            {"id": "AwsSolutions-L1", "reason": "Lambda runtime managed by cdk-s3-vectors construct"}
        ],
        apply_to_children=True
    )

    NagSuppressions.add_resource_suppressions(
        dataset_embeddings.node.find_child("S3VectorsProvider"),
        [
            {"id": "AwsSolutions-IAM4", "reason": "AWS managed policy used by cdk-s3-vectors construct"},
            {"id": "AwsSolutions-IAM5", "reason": "Wildcard permissions required by cdk-s3-vectors construct"},
            {"id": "AwsSolutions-L1", "reason": "Lambda runtime managed by cdk-s3-vectors construct"}
        ],
        apply_to_children=True
    )

    NagSuppressions.add_resource_suppressions(
        dataset_embeddings_index,
        [
            {"id": "AwsSolutions-IAM4", "reason": "AWS managed policy used by cdk-s3-vectors construct"},
            {"id": "AwsSolutions-IAM5", "reason": "Wildcard permissions required by cdk-s3-vectors construct"},
            {"id": "AwsSolutions-L1", "reason": "Lambda runtime managed by cdk-s3-vectors construct"}
        ],
        apply_to_children=True
    )

    
    ssm.StringParameter(
        stack, "VectorDB_Bucket" + name_postfix,
        parameter_name="/data-analyst/vectordb_bucket" + name_postfix,
        string_value=dataset_embeddings.vector_bucket_name
    )
    ssm.StringParameter(
        stack, "VectorDB_Index" + name_postfix,
        parameter_name="/data-analyst/vectordb_index" + name_postfix,
        string_value=dataset_embeddings_index.index_name
    )

    return dataset_embeddings


class DataStack(Stack):
    def __init__(
        self, 
        scope: Construct, 
        construct_id: str,
        **kwargs
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)

        # Parameters of the embeddings.
        # They have to be consistent across: index creation and runtime search
        self.embedder = DEFAULT_EMBEDDER
        ssm.StringParameter(
            self, "VectorDB_EmbedderParam",
            parameter_name="/data-analyst/vectordb_embedder",
            string_value=self.embedder
        )
        self.embedding_dimension = str(EMBEDDING_DIMENSION)
        ssm.StringParameter(
            self, "VectorDB_DimensionParam",
            parameter_name="/data-analyst/vectordb_dimension",
            string_value=self.embedding_dimension
        )

        # Prod DB
        self.dataset_embeddings = construct_vector_db(self)

        # Dev DB for experiments
        construct_vector_db(self, 'dev')

        # S3 bucket for access logs
        self.access_logs_bucket = s3.Bucket(
            self, "AccessLogsBucket",
            encryption=s3.BucketEncryption.S3_MANAGED,
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            enforce_ssl=True,
            removal_policy=RemovalPolicy.DESTROY
        )
        NagSuppressions.add_resource_suppressions(
            self.access_logs_bucket,
            [{"id": "AwsSolutions-S1", "reason": "Access logs bucket does not need access logging itself"}]
        )

        # S3 bucket for parquet files
        self.athena_data_bucket = s3.Bucket(
            self, "AthenaDataBucket",
            bucket_name=f"datasets-{self.account}-{self.region}",
            encryption=s3.BucketEncryption.S3_MANAGED,
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            enforce_ssl=True,
            removal_policy=RemovalPolicy.DESTROY,
            server_access_logs_bucket=self.access_logs_bucket,
            server_access_logs_prefix="athena-data-bucket/"
        )

        # S3 bucket name parameter to be used by scripts
        ssm.StringParameter(
            self, "DataBucketParam",
            parameter_name="/data-analyst/data-bucket",
            string_value=self.athena_data_bucket.bucket_name
        )

        # S3 bucket for Athena query results
        self.athena_query_results_bucket = s3.Bucket(
            self, "AthenaQueryResultsBucket",
            bucket_name=f"athena-query-results-{self.account}-{self.region}",
            encryption=s3.BucketEncryption.S3_MANAGED,
            block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
            enforce_ssl=True,
            removal_policy=RemovalPolicy.DESTROY,
            server_access_logs_bucket=self.access_logs_bucket,
            server_access_logs_prefix="athena-query-results/"
        )

        ssm.StringParameter(
            self, "AthenaQueryResultsBucketParam",
            parameter_name="/data-analyst/athena-query-results-bucket",
            string_value=self.athena_query_results_bucket.bucket_name
        )

        # Glue Database for Athena tables
        self.glue_database = glue.CfnDatabase(
            self, "DatasetsGlueDatabase",
            catalog_id=self.account,
            database_input=glue.CfnDatabase.DatabaseInputProperty(
                name="datasets",
                description="Database for dataset tables queryable via Athena"
            )
        )

        # Athena Workgroup for dataset queries
        athena_workgroup = athena.CfnWorkGroup(
            self, "AthenaWorkgroup",
            name="datasets-workgroup",
            description="Workgroup for querying datasets with cost tracking and optimization",
            state="ENABLED",
            work_group_configuration=athena.CfnWorkGroup.WorkGroupConfigurationProperty(
                result_configuration=athena.CfnWorkGroup.ResultConfigurationProperty(
                    output_location=f"s3://{self.athena_query_results_bucket.bucket_name}/",
                    encryption_configuration=athena.CfnWorkGroup.EncryptionConfigurationProperty(
                        encryption_option="SSE_S3"
                    )
                ),
                enforce_work_group_configuration=True,
                publish_cloud_watch_metrics_enabled=True,
                engine_version=athena.CfnWorkGroup.EngineVersionProperty(
                    selected_engine_version="AUTO"
                )
            ),
            tags=[
                {
                    "key": "Project",
                    "value": "Datasets"
                },
                {
                    "key": "Environment",
                    "value": "Development"
                },
                {
                    "key": "CostCenter",
                    "value": "DataAnalytics"
                }
            ]
        )
        athena_workgroup.node.add_dependency(self.athena_query_results_bucket)
        ssm.StringParameter(
            self, "AthenaWorkgroupParam",
            parameter_name="/data-analyst/athena-workgroup",
            string_value=athena_workgroup.name
        )

        # Athena powered by DuckDB: a second workgroup, with Athena-managed query results (24 h retention),
        # which are needed to read results as Apache Arrow. The engine v3 workgroup above stays as fallback.
        # The first DuckDB workgroup in an account creates the service-linked role AWSServiceRoleForAmazonAthena
        # with the deploying credentials (iam:CreateServiceLinkedRole), see the README prerequisites.
        duckdb_available = not Token.is_unresolved(self.region) and self.region in DUCKDB_REGIONS
        self.athena_engine = self.node.try_get_context("athenaEngine") or ("duckdb" if duckdb_available else "v3")
        if self.athena_engine not in ATHENA_ENGINES:
            raise ValueError(f"athenaEngine must be one of {ATHENA_ENGINES}, got '{self.athena_engine}'")
        if self.athena_engine == "duckdb" and not duckdb_available:
            raise ValueError(f"Athena powered by DuckDB is not available in {self.region}: use -c athenaEngine=v3. "
                             f"Available Regions: {', '.join(sorted(DUCKDB_REGIONS))}")
        duckdb_workgroup_name = ""
        if duckdb_available:
            duckdb_workgroup = athena.CfnWorkGroup(
                self, "AthenaDuckDBWorkgroup",
                name="datasets-duckdb-workgroup",  # 'duckdb', 'athena-duckdb' and 'athenaduckdb' are reserved names
                description="Workgroup for querying datasets with Amazon Athena, powered by DuckDB",
                state="ENABLED",
                work_group_configuration=athena.CfnWorkGroup.WorkGroupConfigurationProperty(
                    managed_query_results_configuration=athena.CfnWorkGroup.ManagedQueryResultsConfigurationProperty(
                        enabled=True
                    ),
                    enforce_work_group_configuration=True,
                    publish_cloud_watch_metrics_enabled=True,
                    engine_version=athena.CfnWorkGroup.EngineVersionProperty(
                        selected_engine_version="DuckDB"
                    )
                ),
                tags=[{"key": "Project", "value": "Datasets"}]
            )
            duckdb_workgroup_name = duckdb_workgroup.name
        ssm.StringParameter(
            self, "AthenaDuckDBWorkgroupParam",
            parameter_name="/data-analyst/athena-duckdb-workgroup",
            string_value=duckdb_workgroup_name or "none"
        )
        # Engine used by the agent. Changing the parameter switches the engine for new sessions, without a redeploy.
        ssm.StringParameter(
            self, "AthenaEngineParam",
            parameter_name="/data-analyst/athena-engine",
            string_value=self.athena_engine
        )

        # Lambda function to automatically create Glue tables when Parquet files are uploaded
        lambda_dir = Path(__file__).parent.parent / "lambda"

        # IAM role for Lambda with Glue and S3 permissions
        lambda_role = iam.Role(
            self, "GlueTableCreatorLambdaRole",
            assumed_by=iam.ServicePrincipal("lambda.amazonaws.com"),
            managed_policies=[
                iam.ManagedPolicy.from_aws_managed_policy_name("service-role/AWSLambdaBasicExecutionRole")
            ],
            description="Execution role for Glue table creator Lambda function"
        )
        
        # Grant Lambda permissions to read from S3
        self.athena_data_bucket.grant_read(lambda_role)
        
        # Grant Lambda permissions to create/update Glue tables
        lambda_role.add_to_policy(iam.PolicyStatement(
            effect=iam.Effect.ALLOW,
            actions=[
                "glue:CreateTable",
                "glue:UpdateTable",
                "glue:GetTable",
                "glue:GetDatabase",
                "glue:CreatePartition",
                "glue:GetPartitions",
                "glue:GetPartition"
            ],
            resources=[
                f"arn:aws:glue:{self.region}:{self.account}:catalog",
                f"arn:aws:glue:{self.region}:{self.account}:database/{self.glue_database.ref}",
                f"arn:aws:glue:{self.region}:{self.account}:table/{self.glue_database.ref}/*"
            ]
        ))

        NagSuppressions.add_resource_suppressions(
            lambda_role,
            [
                {"id": "AwsSolutions-IAM4", "reason": "AWSLambdaBasicExecutionRole is required for CloudWatch Logs"},
                {"id": "AwsSolutions-IAM5", "reason": "S3 read permissions and Glue table wildcard required for dynamic table creation"}
            ],
            apply_to_children=True
        )

        # This separates the heavy pyarrow dependency from the function code
        # For Python 3.13: arn:aws:lambda:region:336392948345:layer:AWSSDKPandas-Python313:5
        pyarrow_layer = lambda_.LayerVersion.from_layer_version_arn(
            self, "PyArrowLayer",
            layer_version_arn=f"arn:aws:lambda:{self.region}:336392948345:layer:AWSSDKPandas-Python313:5"
        )

        # Shared layer providing the AWS Solutions user-agent hook to every
        # Python Lambda in the solution. Exposed so other stacks can reuse it.
        self.solution_user_agent_layer = lambda_.LayerVersion(
            self, "SolutionUserAgentLayer",
            code=lambda_.Code.from_asset(
                str(Path(__file__).parent.parent / "layers" / "solution_user_agent")
            ),
            compatible_runtimes=[
                lambda_.Runtime.PYTHON_3_13,
                lambda_.Runtime.PYTHON_3_14,
            ],
            description="AWS Solutions usage-tracking user-agent hook (solution_user_agent)",
        )

        glue_table_creator = lambda_.Function(
            self, "GlueTableCreatorFunction",
            runtime=lambda_.Runtime.PYTHON_3_13,
            handler="create_glue_table.lambda_handler",
            code=lambda_.Code.from_asset(
                str(lambda_dir / "parse_dataset"),
                exclude=["requirements.txt", "__pycache__"]
            ),
            role=lambda_role,
            layers=[pyarrow_layer, self.solution_user_agent_layer],
            timeout=Duration.minutes(15), # Keeping the Lambda duration maximum for large parquet files
            memory_size=10240,  # Keeping the memory high for large parquet files
            environment={
                "GLUE_DATABASE_NAME": self.glue_database.ref,
                "BUCKET_NAME": self.athena_data_bucket.bucket_name,
                "USER_AGENT_STRING": SOLUTION_USER_AGENT
            },
            description="Automatically creates Glue tables when new Parquet files are uploaded"
        )

        NagSuppressions.add_resource_suppressions(
            glue_table_creator,
            [{"id": "AwsSolutions-L1", "reason": "Python 3.13 used for AWSSDKPandas Lambda layer compatibility"}]
        )
        
        # S3 event notification to trigger Lambda for .parquet files in datasets/ prefix
        self.athena_data_bucket.add_event_notification(
            s3.EventType.OBJECT_CREATED,
            s3n.LambdaDestination(glue_table_creator),
            s3.NotificationKeyFilter(
                prefix="datasets/",
                suffix=".parquet"
            )
        )

        # IAM role for Vector DB Lambda indexer
        vector_db_lambda_role = iam.Role(
            self, "VectorDB_IndexerLambdaRole",
            assumed_by=iam.ServicePrincipal("lambda.amazonaws.com"),
            managed_policies=[
                iam.ManagedPolicy.from_aws_managed_policy_name("service-role/AWSLambdaBasicExecutionRole")
            ],
            description="Execution role for Vector DB indexer Lambda function"
        )
        # Grant Lambda permissions to read from S3
        self.athena_data_bucket.grant_read(vector_db_lambda_role)

        # Grant Lambda permissions to index dataset
        vector_db_lambda_role.add_to_policy(
            iam.PolicyStatement(
                effect=iam.Effect.ALLOW,
                actions=[
                    "s3vectors:QueryVectors", 
                    "s3vectors:GetVectors",
                    "s3vectors:CreateIndex",
                    "s3vectors:GetIndex",
                    "s3vectors:ListIndexes",
                    "s3vectors:PutVectors"
                ],
                resources=[
                    f"arn:aws:s3vectors:{self.region}:{self.account}:bucket/{self.dataset_embeddings.vector_bucket_name}/index/*"
                ]
            ),
        )

        # Grant Lambda permissions to invoke Bedrock embedding models
        vector_db_lambda_role.add_to_policy(
            iam.PolicyStatement(
                sid="BedrockModelInvocation",
                effect=iam.Effect.ALLOW,
                actions=[
                    "bedrock:InvokeModel",
                    "bedrock:InvokeModelWithResponseStream"
                ],
                resources=[
                    "arn:aws:bedrock:*::foundation-model/*",
                    f"arn:aws:bedrock:{self.region}:{self.account}:*"
                ]
            )
        )
        vector_db_lambda_role.add_to_policy(
            iam.PolicyStatement(
                effect=iam.Effect.ALLOW,
                actions=[
                    "ssm:GetParameter", 
                    "ssm:GetParameters"
                ],
                resources=[
                    f"arn:aws:ssm:{self.region}:{self.account}:parameter/data-analyst/*"
                ]
            )
        )

        NagSuppressions.add_resource_suppressions(
            vector_db_lambda_role,
            [
                {"id": "AwsSolutions-IAM4", "reason": "AWSLambdaBasicExecutionRole is required for CloudWatch Logs"},
                {"id": "AwsSolutions-IAM5", "reason": "Wildcards required for S3 read, S3 Vectors index operations, Bedrock foundation models, and SSM parameters"}
            ],
            apply_to_children=True
        )


        vector_db_indexer = lambda_.Function(
            self, "VectorDB_IndexerFunction",
            runtime=lambda_.Runtime.PYTHON_3_14,
            handler="indexer.lambda_handler",
            code=lambda_.Code.from_asset(
                str(lambda_dir / "indexer_dataset"),
                exclude=["requirements.txt", "__pycache__"]
            ),
            role=vector_db_lambda_role,
            layers=[self.solution_user_agent_layer],
            environment={
                "BUCKET_NAME": self.athena_data_bucket.bucket_name,
                "USER_AGENT_STRING": SOLUTION_USER_AGENT
            },
            description="Automatically index datasets when new metadata files are uploaded"
        )

        NagSuppressions.add_resource_suppressions(
            vector_db_indexer,
            [{"id": "AwsSolutions-L1", "reason": "Python 3.14 is the latest GA Lambda runtime; newer runtimes are in public preview and not suitable for production"}],
        )
        
        # S3 event notification to trigger Lambda for .parquet files in datasets/ prefix
        self.athena_data_bucket.add_event_notification(
            s3.EventType.OBJECT_CREATED,
            s3n.LambdaDestination(vector_db_indexer),
            s3.NotificationKeyFilter(
                prefix="metadata/",
                suffix=".json"
            )
        )

        NagSuppressions.add_resource_suppressions_by_path(
            self,
            f"/{self.stack_name}/BucketNotificationsHandler050a0587b7544547bf325f094a3db834/Role/Resource",
            [{"id": "AwsSolutions-IAM4", "reason": "CDK internal BucketNotificationsHandler requires AWSLambdaBasicExecutionRole"}]
        )