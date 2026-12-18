import { ApiCheck, AssertionBuilder } from 'checkly/constructs'

// PAYMENT_SERVICE_URL is resolved by Checkly at run time: `checkly test -e` for a local run,
// an account environment variable for a deployed check.
new ApiCheck('payment-service-health', {
  name: 'payment-service health',
  request: {
    method: 'GET',
    url: '{{PAYMENT_SERVICE_URL}}/actuator/health',
    assertions: [
      AssertionBuilder.statusCode().equals(200),
      AssertionBuilder.jsonBody('$.status').equals('UP'),
    ],
  },
})
