/// <reference path="types.ts"" />
'use strict';

/**
 * Helpers to mock the AWS SDK Services using sinon.js under the hood
 * Mocking is done in two steps:
 * - mock of the constructor for the service on AWS.
 * - mock of the method on the service.
 **/

import type { SinonExpectation, SinonSpy, SinonStubbedInstance } from 'sinon';
import sinon from 'sinon';
import traverse from 'neotraverse/legacy';
import { Readable } from 'stream';

import { SNSClient } from '@aws-sdk/client-sns';
import { S3Client } from '@aws-sdk/client-s3';
import { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import { DynamoDBDocumentClient } from '@aws-sdk/lib-dynamodb';
import { LambdaClient } from '@aws-sdk/client-lambda';
import { CloudFrontClient } from '@aws-sdk/client-cloudfront';
import { CloudSearchDomainClient } from '@aws-sdk/client-cloudsearch-domain';
import { SESClient } from '@aws-sdk/client-ses';
import { CloudFormationClient } from '@aws-sdk/client-cloudformation';
import { SQSClient } from '@aws-sdk/client-sqs';

import {
  type ReplaceFn,
  type ClientName,
  type MethodName,
  type NestedClientName,
  type NestedMethodName,
  type Client,
  type AWSCallback,
  type AWSRequest,
  type SERVICES,
  type Service,
  type MaybeSoninProxy,
  type Replace,
  type ValueType,
  type MethodMock,
} from './types.js';

// TYPES -----------------------------------
// Client registry type - index returns always defined constructor (runtime guarantees this)
type ClientRegistry = {
  [key: string]: new (...args: any[]) => any;
};

// AWS type to be exported
type AWS_MOCK = {
  mock: typeof mock;
  remock: typeof remock;
  restore: typeof restore;
  setSDK: typeof setSDK;
  setSDKInstance: typeof setSDKInstance;
  clients: ClientRegistry;
};

/**
 * Default client registry mapping service names to their v3 client classes.
 * In v3, there is no monolithic AWS object. Each service has its own client package.
 * This registry provides the mapping from the friendly service name used in mock()
 * to the actual v3 client constructor class.
 */
/**
 * Wrapper constructor for DynamoDBDocumentClient that accepts config options
 * (like the v2 DynamoDB.DocumentClient) instead of requiring a DynamoDBClient instance.
 * In v3, DynamoDBDocumentClient wraps an existing DynamoDBClient.
 */
function createDynamoDBDocumentClientWrapper(): new (...args: any[]) => any {
  function DocumentClientWrapper(this: any, ...args: any[]) {
    const ddbClient = new DynamoDBClient(args[0] || {});
    const docClient = DynamoDBDocumentClient.from(ddbClient);
    // Copy all properties and methods from docClient to this
    Object.setPrototypeOf(this, Object.getPrototypeOf(docClient));
    Object.assign(this, docClient);
  }
  DocumentClientWrapper.prototype = Object.create(DynamoDBDocumentClient.prototype);
  return DocumentClientWrapper as any;
}

const defaultClientRegistry: Record<string, new (...args: any[]) => any> = {
  SNS: SNSClient,
  S3: S3Client,
  DynamoDB: DynamoDBClient,
  'DynamoDB.DocumentClient': createDynamoDBDocumentClientWrapper(),
  Lambda: LambdaClient,
  CloudFront: CloudFrontClient,
  CloudSearchDomain: CloudSearchDomainClient,
  SES: SESClient,
  CloudFormation: CloudFormationClient,
  SQS: SQSClient,
};

// PACKAGE ---------------------------------
// Client registry - maps service names to their v3 client constructor classes
let _clientRegistry: Record<string, new (...args: any[]) => any> = { ...defaultClientRegistry };

// AWS that is exported to the client
const AWS: AWS_MOCK = {
  mock: mock,
  remock: remock,
  restore: restore,
  setSDK: setSDK,
  setSDKInstance: setSDKInstance,
  get clients() {
    return _clientRegistry;
  },
};
const services: SERVICES = {};

/**
 * Converts a method name to the expected v3 command name.
 * e.g. 'publish' -> 'PublishCommand', 'getObject' -> 'GetObjectCommand'
 */
function methodToCommandName(method: string): string {
  return method.charAt(0).toUpperCase() + method.slice(1) + 'Command';
}

/**
 * Extracts the method name from a v3 command constructor name.
 * e.g. 'PublishCommand' -> 'publish', 'GetObjectCommand' -> 'getObject'
 */
function commandNameToMethod(commandName: string): string {
  const withoutSuffix = commandName.replace(/Command$/, '');
  return withoutSuffix.charAt(0).toLowerCase() + withoutSuffix.slice(1);
}

/**
 * Explicitly sets the path to load client modules from.
 * In v3, this sets a custom client registry loaded from a module path.
 * @param path path for the client module registry.
 */
async function setSDK(path: string): Promise<void> {
  const mod = require(path);
  _clientRegistry = {};
  // Build registry from module exports - look for classes ending in 'Client'
  for (const key of Object.keys(mod)) {
    if (typeof mod[key] === 'function' && key.endsWith('Client')) {
      const serviceName = key.replace(/Client$/, '');
      _clientRegistry[serviceName] = mod[key];
    }
  }
  // If no clients were found, treat the module as a plain registry object
  if (Object.keys(_clientRegistry).length === 0) {
    _clientRegistry = mod;
  }
}

/**
 * Explicitly sets the client registry instance to be used.
 * @param sdk the client registry mapping service names to client constructors.
 */
function setSDKInstance(sdk: Record<string, new (...args: any[]) => any>): void {
  _clientRegistry = {};
  // If sdk has entries that look like client constructors, build registry from it
  for (const key of Object.keys(sdk)) {
    if (typeof sdk[key] === 'function') {
      _clientRegistry[key] = sdk[key];
    }
  }
}

/**
 * Stubs the service and registers the method that needs to be mocked.
 *
 * @param service AWS service to mock (e.g. SNS).
 * @param method method on AWS service to mock (e.g. `publish` for SNS).
 * @param replace string or function to replace the method.
 */
function mock(
  service: NestedClientName,
  method: NestedMethodName,
  replace: ReplaceFn
): Replace;
function mock(
  service: ClientName,
  method: MethodName,
  replace: ReplaceFn
): Replace {
  // If the service does not exist yet, we need to create and stub it.
  if (!services[service]) {
    const ClientConstructor = resolveClientConstructor(service);
    if (!ClientConstructor) {
      throw new Error(`Service ${service} is not recognized. Register it via setSDKInstance().`);
    }

    const service_to_add: Service = {
      // Save the real constructor so we can invoke it later on.
      Constructor: ClientConstructor,
      methodMocks: {},
      invoked: false,
    };

    services[service] = service_to_add;
    mockService(service);
  }

  const serviceObj = services[service] as Service; // we know it's `Service` because `services[service]` is defined here
  const methodName = method as MethodName;

  // Register the method to be mocked out.
  if (!serviceObj.methodMocks[methodName]) {
    // Adding passed mock method
    if (serviceObj !== undefined) serviceObj.methodMocks[methodName] = { replace: replace };

    // If the constructor was already invoked, we need to mock the method here.
    if (serviceObj.invoked) {
      serviceObj.clients?.forEach((client: Client) => {
        mockServiceMethod(service, client, methodName, replace);
      });
    }
  }

  // we know it's defined because we've defined `serviceObj.methodMocks[methodName]` above.
  const methodMockObj = serviceObj.methodMocks[methodName] as ValueType<MethodMock, keyof MethodMock>;

  return methodMockObj;
}

/**
 * Resolves the client constructor for a given service name.
 * Supports dot-notation for nested services (e.g., 'DynamoDB.DocumentClient').
 *
 * @param service service name to resolve.
 * @returns the client constructor class or undefined.
 */
function resolveClientConstructor(service: string): (new (...args: any[]) => any) | undefined {
  // Check exact match first (handles 'DynamoDB.DocumentClient' etc.)
  if (_clientRegistry[service]) {
    return _clientRegistry[service];
  }
  // Try using traverse for nested lookups
  try {
    const result = traverse(_clientRegistry).get(service.split('.'));
    if (typeof result === 'function') {
      return result;
    }
  } catch {
    // not found
  }
  return undefined;
}

/**
 * Stubs the service and registers the method that needs to be re-mocked.
 *
 * @param service AWS service to mock (e.g. DynamoDB).
 * @param method method on AWS service to mock (e.g. `putItem` for DynamoDB).
 * @param replace string or function to replace the method.
 */
function remock(service: NestedClientName, method: NestedMethodName, replace: ReplaceFn): void;
function remock(
  service: ClientName,
  method: MethodName,
  replace: ReplaceFn
) {
  // If the method is inside the service, we restore the method
  if (services[service]?.methodMocks[method]) {
    restoreMethod(service, method);

    const service_obj = services[service];
    if (service_obj !== undefined) {
      service_obj.methodMocks[method] = {
        replace: replace,
      };
    }
  }

  const methodName = method as MethodName;
  // We check if the service was invoked or not. If it was, we mock the service method with the `replace` function
  if (services[service]?.invoked) {
    services[service]?.clients?.forEach((client: Client) => {
      mockServiceMethod(service, client, methodName, replace);
    });
  }

  return services[service]?.methodMocks[method];
}

/**
 * Stub the constructor for the service on AWS.
 * In v3, this stubs the client constructor in the registry so that
 * new instances get their methods mocked.
 *
 * @param service AWS service to mock (e.g. SNS).
 * @returns the stubbed service.
 */
function mockService(service: ClientName) {
  const service_obj = services[service];

  if (service_obj) {
    // Store original prototype methods so we can restore them later
    const OriginalConstructor = service_obj.Constructor;
    const originalSend = OriginalConstructor.prototype.send;

    // Create a stub for tracking purposes
    const serviceStub = sinon.stub().callsFake(function (this: any, ...args: any[]) {
      service_obj.invoked = true;

      /**
       * Create an instance of the service by calling the real constructor
       * we stored before. E.g. const client = new SNSClient({})
       * This is necessary in order to mock methods on the service.
       */
      const client = new OriginalConstructor(...args);
      service_obj.clients = service_obj.clients || [];
      service_obj.clients.push(client);

      // Once this has been triggered we can mock out all the registered methods.
      for (const key in service_obj.methodMocks) {
        const methodKey = key as MethodName;
        const objectMethodMock = service_obj.methodMocks[key];
        if (objectMethodMock) {
          mockServiceMethod(service, client, methodKey, objectMethodMock.replace);
        }
      }
      return client;
    });

    // Replace the constructor in the registry with a wrapped version
    const wrappedConstructor = function (this: any, ...args: any[]) {
      return serviceStub.apply(this, args);
    } as unknown as new (...args: any[]) => any;
    wrappedConstructor.prototype = OriginalConstructor.prototype;

    // Copy static methods
    Object.getOwnPropertyNames(OriginalConstructor).forEach(prop => {
      if (prop !== 'prototype' && prop !== 'length' && prop !== 'name') {
        try {
          const descriptor = Object.getOwnPropertyDescriptor(OriginalConstructor, prop);
          if (descriptor) {
            Object.defineProperty(wrappedConstructor, prop, descriptor);
          }
        } catch {
          // skip non-configurable properties
        }
      }
    });

    // Mark as sinon proxy for detection
    (wrappedConstructor as any).isSinonProxy = true;

    // Store the stub and the original constructor reference
    service_obj.stub = serviceStub;
    (service_obj as any)._originalConstructor = OriginalConstructor;
    (service_obj as any)._originalSend = originalSend;

    // Replace in registry
    _clientRegistry[service] = wrappedConstructor;
  }
}

/**
 * Wraps a sinon stub or jest mock function as a fully functional replacement function.
 *
 * **Note**:
 *
 * If you want to help us better define the `replace` function (without having to use any), please open a PR
 * (especially if you're a TS wizard 🧙‍♂️).
 * We're not entirely sure if `SinonStubbedInstance<any>` is correct,
 * but we're adding this instead of `replace: any` to maintain specificity.
 *
 * @param replace function to wrap the stub with.
 * @returns the stub wrapped with the given function.
 */
function wrapTestStubReplaceFn(replace: ReplaceFn | MaybeSoninProxy | SinonStubbedInstance<any>) {
  if (typeof replace !== 'function' || !(replace._isMockFunction || replace.isSinonProxy)) {
    return replace;
  }

  return (params: any, callback: any) => {
    // If only one argument is provided, it is the callback
    let cb: any;
    if (callback === undefined || !callback) {
      cb = params;
    }

    // If not, the callback is the passed cb
    else {
      cb = callback;
    }

    // Spy on the users callback so we can later on determine if it has been called in their replace
    const cbSpy = sinon.spy(cb);
    try {
      // The replace function can also be a `functionStub`.
      // Call the users replace, check how many parameters it expects to determine if we should pass in callback only, or also parameters
      const result = replace.length === 1 ? (replace as any)(cbSpy) : (replace as any)(params, cbSpy);
      // If the users replace already called the callback, there's no more need for us do it.
      if (cbSpy.called) {
        return;
      }
      if (typeof result.then === 'function') {
        result.then(
          /* istanbul ignore next */
          (val: any) => cb(undefined, val),
          (err: any) => {
            return cb(err);
          }
        );
      } else {
        cb(undefined, result);
      }
    } catch (err) {
      cb(err);
    }
  };
}

/**
 *  Stubs the method on a service.
 *
 *  All AWS service methods take two arguments:
 *  - `params`: an object.
 *  - `callback`: of the form 'function(err, data) {}'.
 *
 * @param service service in which the method to stub resides in.
 * @param client AWS client.
 * @param method method to stub.
 * @param replace function to stub with.
 * @returns the stubbed service method.
 */
function mockServiceMethod(
  service: ClientName,
  client: Client,
  method: MethodName,
  replace: ReplaceFn
) {
  replace = wrapTestStubReplaceFn(replace);

  //TODO check for undefined behaviour. If "" is passed, it will be undefined
  const service_obj = services[service] as Service;
  // Service type guard
  //if (!service_obj) return;

  //TODO check for undefined behaviour. If "" is passed, it will be undefined
  const serviceMethodMock = service_obj.methodMocks[method] as Replace;
  // Service method mock type guard
  //if (!serviceMethodMock) return;

  // In v3, methods don't exist on the client prototype directly.
  // We add a synthetic method with the method name to support the mock pattern.
  // This allows tests to call client.publish(params, callback) style.
  if (typeof (client as any)[method] === 'undefined') {
    (client as any)[method] = function() {};
  }
  serviceMethodMock.stub = sinon.stub(client, method as string).callsFake(function(this: any, ...args: any[]) {
    let userArgs: string | Function[];
    let userCallback: Function;

    if (typeof args[(args.length || 1) - 1] === 'function') {
      userArgs = args.slice(0, -1);
      userCallback = args[(args.length || 1) - 1];
    } else {
      userArgs = args;
    }

    const havePromises = typeof Promise === 'function';

    let promise: Promise<any> | undefined;
    let resolve: (value: any) => any;
    let reject: (value: any) => any;
    let storedResult: any;

    const tryResolveFromStored = function () {
      if (storedResult && promise) {
        if (typeof storedResult.then === 'function') {
          storedResult.then(resolve, reject);
        } else if (storedResult.reject) {
          reject(storedResult.reject);
        } else {
          resolve(storedResult.resolve);
        }
      }
    };

    const callback = function (err: unknown, data: unknown) {
      if (!storedResult) {
        if (err) {
          storedResult = { reject: err };
        } else {
          storedResult = { resolve: data };
        }
      }
      if (userCallback) {
        userCallback(err, data);
      }
      tryResolveFromStored();
    };

    const request = {
      promise: havePromises
        ? function () {
            if (!promise) {
              promise = new Promise(function (resolve_: any, reject_: any) {
                resolve = resolve_;
                reject = reject_;
              });
            }
            tryResolveFromStored();
            return promise;
          }
        /* istanbul ignore next */ : undefined,
      createReadStream: function () {
        if (storedResult instanceof Readable) {
          return storedResult;
        }
        if (replace instanceof Readable) {
          return replace;
        } else {
          const stream = new Readable();
          stream._read = function () {
            if (typeof replace === 'string' || Buffer.isBuffer(replace)) {
              this.push(replace);
            }
            this.push(null);
          };
          return stream;
        }
      },
      on: function (eventName: string, callback: Function) {
        return this;
      },
      send: function (callback: Function) {
        callback(storedResult.reject, storedResult.resolve);
      },
      abort: function () {},
    };

    // If the value of 'replace' is a function we call it with the arguments.
    if (replace instanceof Function) {
      const concatUserArgs = userArgs.concat([callback]) as [params: never, options: any, callback: any];
      const result = replace.apply(replace, concatUserArgs);
      if (
        storedResult === undefined &&
        result != null &&
        ((typeof result === 'object' && result.then instanceof Function) || result instanceof Readable)
      ) {
        storedResult = result;
        // Suppress potential unhandledRejection in Node.js v20+ by attaching a no-op catch handler.
        // The rejection is still forwarded correctly via tryResolveFromStored -> storedResult.then(resolve, reject).
        if (typeof (storedResult as any).catch === 'function') {
          (storedResult as Promise<any>).catch(() => {});
        }
      }
    }
    // Else we call the callback with the value of 'replace'.
    else {
      callback(null, replace);
    }
    return request as any;
  });
}

/**
 * Restores the mocks for just one method on a service, the entire service, or all mocks.
 *
 * When no parameters are passed, everything will be reset.
 * When only the service is passed, that specific service will be reset.
 * When a service and method are passed, only that method will be reset.
 *
 * @param service service to be restored.
 * @param method method of the service to be restored.
 */
function restore(service?: NestedClientName, method?: NestedMethodName): void;
function restore(service?: ClientName, method?: MethodName) {
  if (!service) {
    restoreAllServices();
  } else {
    if (method) {
      restoreMethod(service, method);
    } else {
      restoreService(service);
    }
  }
}

/**
 * Restores all mocked service and their corresponding methods.
 */
function restoreAllServices() {
  for (let serviceKey in services) {
    const service = serviceKey as ClientName;
    restoreService(service);
  }
}

/**
 * Restores a single mocked service and its corresponding methods.
 * @param service service to be restored.
 */
function restoreService(service: ClientName) {
  if (services[service]) {
    restoreAllMethods(service);

    const serviceObj = services[service];
    if (serviceObj) {
      // Restore the original constructor in the registry
      const originalConstructor = (serviceObj as any)._originalConstructor;
      if (originalConstructor) {
        _clientRegistry[service] = originalConstructor;
      }
    }

    delete services[service];
  } else {
    console.log('Service ' + service + ' was never instantiated yet you try to restore it.');
  }
}

/**
 * Restores all mocked methods on a service.
 * @param service service with the methods to be restored.
 */
function restoreAllMethods(service: ClientName) {
  for (const method in services[service]?.methodMocks) {
    const methodName = method as MethodName;
    restoreMethod(service, methodName);
  }
}

/**
 * Restores a single mocked method on a service.
 * @param service service of the method to be restored.
 * @param method method to be restored.
 * @returns the restored method.
 */
function restoreMethod(service: ClientName, method: MethodName) {
  const methodName = method as string;

  const serviceObj = services[service];

  // Service type guard
  if (!serviceObj) {
    console.log('Method ' + service + ' was never instantiated yet you try to restore it.');
    return;
  }

  // restore this method on all clients
  const serviceClients = services[service]?.clients;
  if (serviceClients) {
    // Iterate over each client and get the mocked method and restore it
    serviceClients.forEach((client: Client) => {
      const mockedClientMethod = client[methodName as keyof typeof client] as SinonSpy;
      if (mockedClientMethod && typeof mockedClientMethod.restore === 'function') {
        mockedClientMethod.restore();
      }
    });
  }
  delete services[service]?.methodMocks[methodName];
}

/**
 * Returns the client registry for use by consumers.
 * In v3, instead of importing the monolithic AWS object, consumers
 * import individual clients from the registry.
 */
function getClientRegistry(): Record<string, new (...args: any[]) => any> {
  return _clientRegistry;
}

export = AWS;
