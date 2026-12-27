import { defineConfig } from 'checkly'
import { RetryStrategyBuilder } from 'checkly/constructs'

export default defineConfig({
  projectName: 'PayConductor',
  logicalId: 'payconductor',
  repoUrl: 'https://github.com/CardozoJavier/payconductor',
  checks: {
    frequency: 10,
    locations: ['eu-central-1'],
    tags: ['payconductor'],
    checkMatch: '**/__checks__/**/*.check.ts',
    retryStrategy: RetryStrategyBuilder.noRetries(),
  },
  cli: {
    runLocation: 'eu-central-1',
    retries: 0,
  },
})
