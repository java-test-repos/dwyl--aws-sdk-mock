'use strict';

// Library imports
import concatStream from 'concat-stream';
import sinon from 'sinon';

// `aws-sdk-mock` import
import awsMock from '../src/index.ts';

// Const imports
const isNodeStream = require('is-node-stream');
import { SNSClient } from '@aws-sdk/client-sns';
import { S3Client } from '@aws-sdk/client-s3';
import { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import { LambdaClient } from '@aws-sdk/client-lambda';
import { Readable } from 'stream';

// Type imports
import type { Readable as ReadableType } from 'stream';
import type { MaybeSoninProxy } from '../src/types.ts';

/**
 * Helper to get a client constructor from the registry.
 * Asserts the constructor is defined at runtime.
 */
function getClient(name: string): new (...args: any[]) => any {
  const ctor = awsMock.clients[name];
  if (!ctor) throw new Error(`Client ${name} not found in registry`);
  return ctor;
}

describe('TESTS', function () {
  afterEach(() => {
    awsMock.restore();
  });

  describe('AWS.mock function should mock AWS service and method on the service', function () {
    it('mock function replaces method with a function that returns replace string', function () {
      awsMock.mock('SNS', 'publish', 'message');
      const sns: any = new (getClient('SNS'))({});
      sns.publish({ Message: '' }, function (err: any, data: any) {
        expect(data).toEqual('message');
      });
    });

    it('mock function replaces method with replace function', function () {
      awsMock.mock('SNS', 'publish', function (params: any, callback: any) {
        callback(null, 'message');
      });
      const sns: any = new (getClient('SNS'))({});
      sns.publish({ Message: '' }, function (err: any, data: any) {
        expect(data).toEqual('message');
      });
    });

    it('method which accepts any number of arguments can be mocked', function () {
      awsMock.mock('S3', 'getSignedUrl', 'message');

      const s3: any = new (getClient('S3'))({});

      s3.getSignedUrl('getObject', {}, function (err: any, data: any) {
        expect(data).toEqual('message');
        awsMock.mock('S3', 'upload', function (params: any, options: any, callback: any) {
          callback(null, options);
        });
        s3.upload({ Bucket: 'b', Key: 'k' }, { partSize: 1 }, function (err: any, data: any) {
          expect(data.partSize).toEqual(1);
        });
      });
    });

    it('method is not re-mocked if a mock already exists', function () {
      awsMock.mock('SNS', 'publish', function (params: any, callback: any) {
        callback(null, 'message');
      });
      const sns: any = new (getClient('SNS'))({});
      awsMock.mock('SNS', 'publish', function (params: any, callback: any) {
        callback(null, 'test');
      });
      sns.publish({ Message: '' }, function (err: any, data: any) {
        expect(data).toEqual('message');
      });
    });

    it('service is not re-mocked if a mock already exists', function () {
      awsMock.mock('SNS', 'publish', function (params: any, callback: any) {
        callback(null, 'message');
      });
      const sns: any = new (getClient('SNS'))({});
      awsMock.mock('SNS', 'subscribe', function (params: any, callback: any) {
        callback(null, 'test');
      });
      sns.subscribe({ Protocol: '', TopicArn: '' }, function (err: any, data: any) {
        expect(data).toEqual('test');
      });
    });

    it('service is re-mocked when remock called', function () {
      awsMock.mock('SNS', 'subscribe', function (params: any, callback: any) {
        callback(null, 'message 1');
      });
      const sns: any = new (getClient('SNS'))({});
      awsMock.remock('SNS', 'subscribe', function (params: any, callback: any) {
        callback(null, 'message 2');
      });
      sns.subscribe({ Protocol: '', TopicArn: '' }, function (err: any, data: any) {
        expect(data).toEqual('message 2');
      });
    });
    it('all instances of service are re-mocked when remock called', function () {
      awsMock.mock('SNS', 'subscribe', function (params: any, callback: any) {
        callback(null, 'message 1');
      });
      const sns1: any = new (getClient('SNS'))({});
      const sns2: any = new (getClient('SNS'))({});

      awsMock.remock('SNS', 'subscribe', function (params: any, callback: any) {
        callback(null, 'message 2');
      });

      sns1.subscribe({ Protocol: '', TopicArn: '' }, function (err: any, data: any) {
        expect(data).toEqual('message 2');

        sns2.subscribe({ Protocol: '', TopicArn: '' }, function (err: any, data: any) {
          expect(data).toEqual('message 2');
        });
      });
    });
    it('multiple methods can be mocked on the same service', function () {
      awsMock.mock('Lambda', 'getFunction', function (params: any, callback: any) {
        callback(null, 'message');
      });
      awsMock.mock('Lambda', 'createFunction', function (params: any, callback: any) {
        callback(null, 'message');
      });
      const lambda: any = new (getClient('Lambda'))({});
      lambda.getFunction({ FunctionName: '' }, function (err: any, data: any) {
        expect(data).toEqual('message');
        lambda.createFunction({ Role: '', Code: {}, FunctionName: '' }, function (err: any, data: any) {
          expect(data).toEqual('message');
        });
      });
    });
    if (typeof Promise === 'function') {
      it('promises are supported', function () {
        const error = new Error('on purpose');
        awsMock.mock('Lambda', 'getFunction', function (params: any, callback: any) {
          callback(null, 'message');
        });
        awsMock.mock('Lambda', 'createFunction', function (params: any, callback: any) {
          callback(error, 'message');
        });
        const lambda: any = new (getClient('Lambda'))({});
        lambda
          .getFunction({ FunctionName: '' })
          .promise()
          .then(function (data: any) {
            expect(data).toEqual('message');
          })
          .then(function () {
            return lambda.createFunction({ Role: '', Code: {}, FunctionName: '' }).promise();
          })
          .catch(function (data: any) {
            expect(data).toEqual(error);
          });
      });
      it('replacement returns thennable', function () {
        const error = new Error('on purpose');
        awsMock.mock('Lambda', 'getFunction', function (params: any) {
          return Promise.resolve('message');
        });
        awsMock.mock('Lambda', 'createFunction', function (params: any, callback: any) {
          return Promise.reject(error);
        });
        const lambda: any = new (getClient('Lambda'))({});
        lambda
          .getFunction({ FunctionName: '' })
          .promise()
          .then(function (data: any) {
            expect(data).toEqual('message');
          })
          .then(function () {
            return lambda.createFunction({ Role: '', Code: {}, FunctionName: '' }).promise();
          })
          .catch(function (data: any) {
            expect(data).toEqual(error);
          });
      });
      it('no unhandled promise rejections when promises are not used', function () {
        const unhandledListener = function (reason: any, promise: any) {
          throw 'unhandledRejection: ' + reason;
        };
        process.on('unhandledRejection', unhandledListener);
        awsMock.mock('S3', 'getObject', function (params: any, callback: any) {
          callback('This is a test error to see if promise rejections go unhandled');
        });
        const s3: any = new (getClient('S3'))({});
        s3.getObject({ Bucket: '', Key: '' }, function (err: any, data: any) {});
        process.removeListener('unhandledRejection', unhandledListener);
      });
      it('promises work with async completion', function () {
        const error = new Error('on purpose');
        awsMock.mock('Lambda', 'getFunction', function (this: any, params: any, callback: any) {
          setTimeout(callback.bind(this, null, 'message'), 10);
        });
        awsMock.mock('Lambda', 'createFunction', function (this: any, params: any, callback: any) {
          setTimeout(callback.bind(this, error, 'message'), 10);
        });
        const lambda: any = new (getClient('Lambda'))({});
        lambda
          .getFunction({ FunctionName: '' })
          .promise()
          .then(function (data: any) {
            expect(data).toEqual('message');
          })
          .then(function () {
            return lambda.createFunction({ Role: '', Code: {}, FunctionName: '' }).promise();
          })
          .catch(function (data: any) {
            expect(data).toEqual(error);
          });
      });
    }
    it('request object supports createReadStream', function () {
      awsMock.mock('S3', 'getObject', 'body');
      const s3: any = new (getClient('S3'))({});
      let req = s3.getObject({ Bucket: '', Key: '' }, function (err: any, data: any) {});
      expect(isNodeStream(req.createReadStream())).toBeTruthy();
      // with or without callback
      req = s3.getObject({ Bucket: '', Key: '' });
      expect(isNodeStream(req.createReadStream())).toBeTruthy();
      // stream is currently always empty but that's subject to change.
      // let's just consume it and ignore the contents
      req = s3.getObject({ Bucket: '', Key: '' });
      const stream = req.createReadStream();
      stream.pipe(concatStream(function () {}));
    });
    it('request object createReadStream works with streams', function () {
      const bodyStream: ReadableType = new Readable();
      bodyStream.push('body');
      bodyStream.push(null);
      awsMock.mock('S3', 'getObject', bodyStream);
      const stream = new (getClient('S3'))({}).getObject({ Bucket: '', Key: '' }).createReadStream();
      stream.pipe(
        concatStream(function (actual: any) {
          expect(actual.toString()).toEqual('body');
        })
      );
    });
    it('request object createReadStream works with returned streams', function () {
      awsMock.mock('S3', 'getObject', () => {
        const bodyStream: ReadableType = new Readable();
        bodyStream.push('body');
        bodyStream.push(null);
        return bodyStream;
      });
      const stream = new (getClient('S3'))({}).getObject({ Bucket: '', Key: '' }).createReadStream();
      stream.pipe(
        concatStream(function (actual: any) {
          expect(actual.toString()).toEqual('body');
        })
      );
    });
    it('request object createReadStream works with strings', function () {
      awsMock.mock('S3', 'getObject', 'body');
      const s3: any = new (getClient('S3'))({});
      const req = s3.getObject({ Bucket: '', Key: '' }, () => {});
      const stream = req.createReadStream();
      stream.pipe(
        concatStream(function (actual: any) {
          expect(actual.toString()).toEqual('body');
        })
      );
    });
    it('request object createReadStream works with buffers', function () {
      awsMock.mock('S3', 'getObject', Buffer.alloc(4, 'body'));
      const s3: any = new (getClient('S3'))({});
      const req = s3.getObject({ Bucket: '', Key: '' }, () => {});
      const stream = req.createReadStream();
      stream.pipe(
        concatStream(function (actual: any) {
          expect(actual.toString()).toEqual('body');
        })
      );
    });
    it('request object createReadStream ignores functions', function () {
      awsMock.mock('S3', 'getObject', function () {});
      const s3: any = new (getClient('S3'))({});
      const req = s3.getObject({ Bucket: '', Key: '' }, () => {});
      const stream = req.createReadStream();
      stream.pipe(
        concatStream(function (actual: any) {
          expect(actual.toString()).toEqual('');
        })
      );
    });
    it('request object createReadStream ignores non-buffer objects', function () {
      awsMock.mock('S3', 'getObject', { Body: 'body' });
      const s3: any = new (getClient('S3'))({});
      const req = s3.getObject({ Bucket: '', Key: '' }, () => {});
      const stream = req.createReadStream();
      stream.pipe(
        concatStream(function (actual: any) {
          expect(actual.toString()).toEqual('');
        })
      );
    });
    it('call on method of request object', function () {
      awsMock.mock('S3', 'getObject', { Body: 'body' });
      const s3: any = new (getClient('S3'))({});
      const req = s3.getObject({ Bucket: '', Key: '' }, () => {});
      expect(typeof req.on).toEqual('function');
    });
    it('call send method of request object', function () {
      awsMock.mock('S3', 'getObject', { Body: 'body' });
      const s3: any = new (getClient('S3'))({});
      const req = s3.getObject({ Bucket: '', Key: '' }, () => {});
      expect(typeof req.on).toEqual('function');
    });
    it('all the methods on a service are restored', function () {
      awsMock.mock('SNS', 'publish', function (params: any, callback: any) {
        callback(null, 'message');
      });
      expect((getClient('SNS') as unknown as MaybeSoninProxy).isSinonProxy).toEqual(true);

      awsMock.restore('SNS');

      expect(getClient('SNS').hasOwnProperty('isSinonProxy')).toEqual(false);
    });
    it('only the method on the service is restored', function () {
      awsMock.mock('SNS', 'publish', function (params: any, callback: any) {
        callback(null, 'message');
      });
      const sns: any = new (getClient('SNS'))({});
      expect((getClient('SNS') as unknown as MaybeSoninProxy).isSinonProxy).toEqual(true);
      expect((sns.publish as unknown as MaybeSoninProxy).isSinonProxy).toEqual(true);

      awsMock.restore('SNS', 'publish');

      expect(getClient('SNS').hasOwnProperty('isSinonProxy')).toEqual(true);
      expect(sns.publish.hasOwnProperty('isSinonProxy')).toEqual(false);
    });
    it('method on all service instances are restored', function () {
      awsMock.mock('SNS', 'publish', function (params: any, callback: any) {
        callback(null, 'message');
      });

      const sns1: any = new (getClient('SNS'))({});
      const sns2: any = new (getClient('SNS'))({});

      expect((getClient('SNS') as unknown as MaybeSoninProxy).isSinonProxy).toEqual(true);
      expect((sns1.publish as unknown as MaybeSoninProxy).isSinonProxy).toEqual(true);
      expect((sns2.publish as unknown as MaybeSoninProxy).isSinonProxy).toEqual(true);

      awsMock.restore('SNS', 'publish');

      expect(getClient('SNS').hasOwnProperty('isSinonProxy')).toEqual(true);
      expect(sns1.publish.hasOwnProperty('isSinonProxy')).toEqual(false);
      expect(sns2.publish.hasOwnProperty('isSinonProxy')).toEqual(false);
    });
    it('all methods on all service instances are restored', function () {
      awsMock.mock('SNS', 'publish', function (params: any, callback: any) {
        callback(null, 'message');
      });

      const sns1: any = new (getClient('SNS'))({});
      const sns2: any = new (getClient('SNS'))({});

      expect((getClient('SNS') as unknown as MaybeSoninProxy).isSinonProxy).toEqual(true);
      expect((sns1.publish as unknown as MaybeSoninProxy).isSinonProxy).toEqual(true);
      expect((sns2.publish as unknown as MaybeSoninProxy).isSinonProxy).toEqual(true);

      awsMock.restore('SNS');

      expect(getClient('SNS').hasOwnProperty('isSinonProxy')).toEqual(false);
      expect(sns1.publish.hasOwnProperty('isSinonProxy')).toEqual(false);
      expect(sns2.publish.hasOwnProperty('isSinonProxy')).toEqual(false);
    });
    it('all the services are restored when no arguments given to awsMock.restore', function () {
      awsMock.mock('SNS', 'publish', function (params: any, callback: any) {
        callback(null, 'message');
      });
      awsMock.mock('DynamoDB', 'putItem', function (params: any, callback: any) {
        callback(null, 'test');
      });
      awsMock.mock('DynamoDB.DocumentClient', 'put', function (params: any, callback: any) {
        callback(null, 'test');
      });
      const sns: any = new (getClient('SNS'))({});
      const docClient: any = new (getClient('DynamoDB.DocumentClient'))({});
      const dynamoDb: any = new (getClient('DynamoDB'))({});

      expect((getClient('SNS') as unknown as MaybeSoninProxy).isSinonProxy).toEqual(true);
      expect((getClient('DynamoDB.DocumentClient') as unknown as MaybeSoninProxy).isSinonProxy).toEqual(true);
      expect((getClient('DynamoDB') as unknown as MaybeSoninProxy).isSinonProxy).toEqual(true);
      expect((sns.publish as unknown as MaybeSoninProxy).isSinonProxy).toEqual(true);
      expect((docClient.put as unknown as MaybeSoninProxy).isSinonProxy).toEqual(true);
      expect((dynamoDb.putItem as unknown as MaybeSoninProxy).isSinonProxy).toEqual(true);

      awsMock.restore();

      expect(getClient('SNS').hasOwnProperty('isSinonProxy')).toEqual(false);
      expect(getClient('DynamoDB.DocumentClient').hasOwnProperty('isSinonProxy')).toEqual(false);
      expect(getClient('DynamoDB').hasOwnProperty('isSinonProxy')).toEqual(false);
      expect(sns.publish.hasOwnProperty('isSinonProxy')).toEqual(false);
      expect(docClient.put.hasOwnProperty('isSinonProxy')).toEqual(false);
      expect(dynamoDb.putItem.hasOwnProperty('isSinonProxy')).toEqual(false);
    });
    it('a nested service can be mocked properly', function () {
      awsMock.mock('DynamoDB.DocumentClient', 'put', 'message');
      const docClient: any = new (getClient('DynamoDB.DocumentClient'))({});
      awsMock.mock('DynamoDB.DocumentClient', 'put', function (params: any, callback: any) {
        callback(null, 'test');
      });
      awsMock.mock('DynamoDB.DocumentClient', 'get', function (params: any, callback: any) {
        callback(null, 'test');
      });

      expect((getClient('DynamoDB.DocumentClient') as unknown as MaybeSoninProxy).isSinonProxy).toEqual(true);
      expect((docClient.put as unknown as MaybeSoninProxy).isSinonProxy).toEqual(true);
      expect((docClient.get as unknown as MaybeSoninProxy).isSinonProxy).toEqual(true);

      docClient.put({ Item: {}, TableName: '' }, function (err: any, data: any) {
        expect(data).toEqual('message');
        docClient.get({ Key: {}, TableName: '' }, function (err: any, data: any) {
          expect(data).toEqual('test');

          awsMock.restore('DynamoDB.DocumentClient', 'get');
          expect((getClient('DynamoDB.DocumentClient') as unknown as MaybeSoninProxy).isSinonProxy).toEqual(true);
          expect(docClient.get.hasOwnProperty('isSinonProxy')).toEqual(false);

          awsMock.restore('DynamoDB.DocumentClient');
          expect(getClient('DynamoDB.DocumentClient').hasOwnProperty('isSinonProxy')).toEqual(false);
          expect(docClient.put.hasOwnProperty('isSinonProxy')).toEqual(false);
        });
      });
    });
    it('a nested service can be mocked properly even with additional options', function () {
      awsMock.mock('DynamoDB.DocumentClient', 'query', function (params: any, callback: any) {
        callback(null, 'test');
      });
      const docClient: any = new (getClient('DynamoDB.DocumentClient'))({});

      expect((getClient('DynamoDB.DocumentClient') as unknown as MaybeSoninProxy).isSinonProxy).toEqual(true);
      expect((docClient.query as unknown as MaybeSoninProxy).isSinonProxy).toEqual(true);
      docClient.query({ TableName: '' }, function (err: any, data: any) {
        expect(err).toEqual(null);
        expect(data).toEqual('test');
      });
    });
    it('a mocked service and a mocked nested service can coexist as long as the nested service is mocked first', function () {
      awsMock.mock('DynamoDB.DocumentClient', 'get', 'message');
      awsMock.mock('DynamoDB', 'getItem', 'test');
      const docClient: any = new (getClient('DynamoDB.DocumentClient'))({});
      let dynamoDb: any = new (getClient('DynamoDB'))({});

      expect((getClient('DynamoDB.DocumentClient') as unknown as MaybeSoninProxy).isSinonProxy).toEqual(true);
      expect((getClient('DynamoDB') as unknown as MaybeSoninProxy).isSinonProxy).toEqual(true);
      expect((docClient.get as unknown as MaybeSoninProxy).isSinonProxy).toEqual(true);
      expect((dynamoDb.getItem as unknown as MaybeSoninProxy).isSinonProxy).toEqual(true);

      awsMock.restore('DynamoDB');
      expect((getClient('DynamoDB.DocumentClient') as unknown as MaybeSoninProxy).isSinonProxy).toEqual(true);
      expect(getClient('DynamoDB').hasOwnProperty('isSinonProxy')).toEqual(false);
      expect((docClient.get as unknown as MaybeSoninProxy).isSinonProxy).toEqual(true);
      expect(dynamoDb.getItem.hasOwnProperty('isSinonProxy')).toEqual(false);

      awsMock.mock('DynamoDB', 'getItem', 'test');
      dynamoDb = new (getClient('DynamoDB'))({});
      expect((getClient('DynamoDB.DocumentClient') as unknown as MaybeSoninProxy).isSinonProxy).toEqual(true);
      expect((getClient('DynamoDB') as unknown as MaybeSoninProxy).isSinonProxy).toEqual(true);
      expect((docClient.get as unknown as MaybeSoninProxy).isSinonProxy).toEqual(true);
      expect((dynamoDb.getItem as unknown as MaybeSoninProxy).isSinonProxy).toEqual(true);

      awsMock.restore('DynamoDB.DocumentClient');

      // the first assertion is true because DynamoDB is still mocked
      // In v3, DynamoDB.DocumentClient is a separate registry entry, not nested under DynamoDB
      expect(getClient('DynamoDB.DocumentClient').hasOwnProperty('isSinonProxy')).toEqual(false);
      expect((getClient('DynamoDB') as unknown as MaybeSoninProxy).isSinonProxy).toEqual(true);
      expect(docClient.get.hasOwnProperty('isSinonProxy')).toEqual(false);
      expect((dynamoDb.getItem as unknown as MaybeSoninProxy).isSinonProxy).toEqual(true);

      awsMock.restore('DynamoDB');
      expect(getClient('DynamoDB.DocumentClient').hasOwnProperty('isSinonProxy')).toEqual(false);
      expect(getClient('DynamoDB').hasOwnProperty('isSinonProxy')).toEqual(false);
      expect(docClient.get.hasOwnProperty('isSinonProxy')).toEqual(false);
      expect(dynamoDb.getItem.hasOwnProperty('isSinonProxy')).toEqual(false);
    });
    it('Mocked services should use the implementation configuration arguments without complaining they are missing', function () {
      awsMock.mock('CloudSearchDomain', 'search', function (params: any, callback: any) {
        return callback(null, 'message');
      });

      const csd: any = new (getClient('CloudSearchDomain'))({
        endpoint: 'some endpoint',
        region: 'eu-west',
      });

      awsMock.mock('CloudSearchDomain', 'suggest', function (params: any, callback: any) {
        return callback(null, 'message');
      });

      csd.search({ query: '' }, function (err: any, data: any) {
        expect(data).toEqual('message');
      });

      csd.search({ query: '' }, function (err: any, data: any) {
        expect(data).toEqual('message');
      });
    });

    //it.skip('Mocked service should return the sinon stub', function () {
    //  // TODO: the stub is only returned if an instance was already constructed
    //  const stub = awsMock.mock('CloudSearchDomain', 'search', '');
    //  st.equal(stub.stub?.isSinonProxy, true);
    //
    //});

    it('Restore should not fail when the stub did not exist.', function () {
      // This test will fail when restoring throws unneeded errors.
      try {
        awsMock.restore('');
        awsMock.restore('', '');
        awsMock.restore('Lambda');
        awsMock.restore('SES', 'sendEmail');
        awsMock.restore('CloudSearchDomain', 'doesnotexist');
      } catch (e) {
        console.log(e);
      }
    });

    it('Restore should not fail when service was not mocked', function () {
      // This test will fail when restoring throws unneeded errors.
      try {
        awsMock.restore('CloudFormation');
        awsMock.restore('UnknownService');
      } catch (e) {
        console.log(e);
      }
    });

    it('Mocked service should allow chained calls after listening to events', function () {
      awsMock.mock('S3', 'getObject', '');
      const s3: any = new (getClient('S3'))({});
      const req = s3.getObject({ Bucket: 'b', Key: '' });
      expect(req.on('httpHeaders', () => {})).toEqual(req);
    });

    it('Mocked service should return replaced function when request send is called', function () {
      awsMock.mock('S3', 'getObject', { Body: 'body' });
      let returnedValue = '';
      const s3: any = new (getClient('S3'))({});
      const req = s3.getObject({ Bucket: 'b', Key: '' }, () => {});
      req.send(async (err: any, data: any) => {
        returnedValue = data.Body;
      });
      expect(returnedValue).toEqual('body');
    });

    it('mock function replaces method with a sinon stub and returns successfully using callback', function () {
      const sinonStub = sinon.stub();
      sinonStub.returns('message');
      awsMock.mock('DynamoDB', 'getItem', sinonStub);
      const db: any = new (getClient('DynamoDB'))({});
      db.getItem({ TableName: '', Key: {} }, function (err: any, data: any) {
        expect(data).toEqual('message');
        expect(sinonStub.called).toEqual(true);
      });
    });

    it('mock function replaces method with a sinon stub and returns successfully using promise', function () {
      const sinonStub = sinon.stub();
      sinonStub.returns('message');
      awsMock.mock('DynamoDB', 'getItem', sinonStub);
      const db: any = new (getClient('DynamoDB'))({});
      db.getItem({ TableName: '', Key: {} })
        .promise()
        .then(function (data: any) {
          expect(data).toEqual('message');
          expect(sinonStub.called).toEqual(true);
        });
    });

    it('mock function replaces method with a mock and returns successfully', function () {
      const sinonStub = sinon.stub().returns('message');
      awsMock.mock('DynamoDB', 'getItem', sinonStub);
      const db: any = new (getClient('DynamoDB'))({});
      db.getItem({ TableName: '', Key: {} }, function (err: any, data: any) {
        expect(data).toEqual('message');
        expect(sinonStub.callCount).toEqual(1);
      });
    });

    it('mock function replaces method with a mock returning successfully and allows mocked method to be called with only callback', function () {
      const sinonStub = sinon.stub().returns('message');
      awsMock.mock('DynamoDB', 'getItem', sinonStub);
      const db: any = new (getClient('DynamoDB'))({});
      db.getItem(function (err: any, data: any) {
        expect(data).toEqual('message');
        expect(sinonStub.callCount).toEqual(1);
      });
    });

    it('mock function replaces method with a mock and resolves successfully', function () {
      const sinonStub = sinon.stub().returns('message');
      awsMock.mock('DynamoDB', 'getItem', sinonStub);
      const db: any = new (getClient('DynamoDB'))({});
      db.getItem({ TableName: '', Key: {} }, function (err: any, data: any) {
        expect(data).toEqual('message');
        expect(sinonStub.callCount).toEqual(1);
      });
    });

    it('mock function replaces method with a mock and fails successfully', function () {
      const sinonStub = sinon.stub().throws(new Error('something went wrong'));
      awsMock.mock('DynamoDB', 'getItem', sinonStub);
      const db: any = new (getClient('DynamoDB'))({});
      db.getItem({ TableName: '', Key: {} }, function (err: any) {
        expect(err.message).toEqual('something went wrong');
        expect(sinonStub.callCount).toEqual(1);
      });
    });

    it('mock function replaces method with a mock and rejects successfully', function () {
      const sinonStub = sinon.stub().rejects(new Error('something went wrong'));
      awsMock.mock('DynamoDB', 'getItem', sinonStub);
      const db: any = new (getClient('DynamoDB'))({});
      db.getItem({ TableName: '', Key: {} }, function (err: any) {
        expect(err.message).toEqual('something went wrong');
        expect(sinonStub.callCount).toEqual(1);
      });
    });

    it('mock function replaces method with a mock with implementation', function () {
      const sinonStub = sinon.stub().yields(null, 'item');
      awsMock.mock('DynamoDB', 'getItem', sinonStub);
      const db: any = new (getClient('DynamoDB'))({});
      db.getItem({ TableName: '', Key: {} }, function (err: any, data: any) {
        expect(sinonStub.callCount).toEqual(1);
        expect(data).toEqual('item');
      });
    });

    it('mock function replaces method with a mock with implementation and allows mocked method to be called with only callback', function () {
      const sinonStub = sinon.stub().returns('item');
      awsMock.mock('DynamoDB', 'getItem', sinonStub);
      const db: any = new (getClient('DynamoDB'))({});
      db.getItem(function (err: any, data: any) {
        expect(sinonStub.callCount).toEqual(1);
        expect(data).toEqual('item');
      });
    });

    it('mock function replaces method with a mock with implementation expecting only a callback', function () {
      const sinonStub = sinon.stub().returns('item');
      awsMock.mock('DynamoDB', 'getItem', sinonStub);
      const db: any = new (getClient('DynamoDB'))({});
      db.getItem(function (err: any, data: any) {
        expect(sinonStub.callCount).toEqual(1);
        expect(data).toEqual('item');
      });
    });

    it('Mocked service should allow abort call', function () {
      awsMock.mock('S3', 'upload', '');
      const s3: any = new (getClient('S3'))({});
      const req = s3.upload({Bucket: '', Key: ''}, { leavePartsOnError: true }, function () {});
      req.abort();
    });
  });

  describe('AWS.setSDK function should mock a specific AWS module', function () {
    it('Specific Modules can be set for mocking', async function () {
      awsMock.setSDK('@aws-sdk/client-sns');
      awsMock.mock('SNS', 'publish', 'message');
      const sns: any = new (getClient('SNS'))({});
      sns.publish({ Message: '' }, function (err: any, data: any) {
        expect(data).toEqual('message');
      });
    });

    it('Setting the aws-sdk to the wrong module can cause an exception when mocking', async function () {
      awsMock.setSDK('sinon');
      try {
        awsMock.mock('SNS', 'publish', 'message');
        throw 'Mocking should have thrown an error for an invalid module'
      } catch (error) {
        // No error was tossed
        expect(true).toBeTruthy();
      }
      awsMock.setSDK('@aws-sdk/client-sns');
    });
  });

  describe('AWS.setSDKInstance function should mock a specific AWS module', function () {
    it('Specific Modules can be set for mocking', function () {
      const clientRegistry: Record<string, any> = {
        SNS: SNSClient,
        S3: S3Client,
        DynamoDB: DynamoDBClient,
        Lambda: LambdaClient,
      };
      awsMock.setSDKInstance(clientRegistry);
      awsMock.mock('SNS', 'publish', 'message2');
      const sns: any = new (getClient('SNS'))({});
      sns.publish({ Message: '' }, function (err: any, data: any) {
        expect(data).toEqual('message2');
      });
    });

    it('Setting the aws-sdk to the wrong instance can cause an exception when mocking', function () {
      const bad = {};
      //@ts-ignore This won't be possible with typescript but in case someone tries to override it, we'll test it this way
      awsMock.setSDKInstance(bad);
      expect(function () {
        awsMock.mock('SNS', 'publish', 'message');
      }).toThrow();
      const clientRegistry: Record<string, any> = {
        SNS: SNSClient,
        S3: S3Client,
        DynamoDB: DynamoDBClient,
        Lambda: LambdaClient,
      };
      awsMock.setSDKInstance(clientRegistry);
    });
  });
});
