#!/usr/bin/env node
import * as cdk from 'aws-cdk-lib/core';
import { InfrastructureStack } from '../lib/infrastructure-stack';
import { Aspects } from 'aws-cdk-lib';
import { AwsSolutionsChecks, NagSuppressions } from 'cdk-nag';

const app = new cdk.App();
const stack = new InfrastructureStack(app, 'InfrastructureStack', {
  stackName: "mwaa-env-4"
  /* For more information, see https://docs.aws.amazon.com/cdk/latest/guide/environments.html */
});

Aspects.of(app).add(new AwsSolutionsChecks())

// CDK Nag suppressions for development environment
NagSuppressions.addStackSuppressions(stack, [
  {
    id: 'AwsSolutions-RDS10',
    reason: 'Deletion protection disabled for dev environment to allow easy cleanup and cost management',
  },
  {
    id: 'AwsSolutions-IAM5',
    reason: 'Wildcards in IAM policies are part of official AWS documentation for MWAA environments and required for proper service functionality',
  },
  {
    id: 'AwsSolutions-VPC7',
    reason: 'VPC flow logs are not enabled to save costs as this is a proof of concept environment',
  },
  {
    id: 'AwsSolutions-IAM4',
    reason: 'Managed policies are added by CDK native constructs and have not been added by the repository editor',
  },
   {
    id: 'AwsSolutions-L1',
    reason: 'Suppress error caused by python_3_14 release in November: https://aws.amazon.com/about-aws/whats-new/2025/11/aws-lambda-python-314/'
  },
])