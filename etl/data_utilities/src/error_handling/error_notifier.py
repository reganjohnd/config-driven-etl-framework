from functools import wraps
import traceback
import boto3
import json
from logging import Logger
from typing import Callable

#https://chatgpt.com/share/66eec284-770c-8000-88d1-7af3bc3dad81


class ErrorNotifier:
    def __init__(self, logger: Logger, aws_handler, aws_region: str = 'eu-west-1'):
        self.logger = logger
        self._aws_handler = aws_handler
        self.lambda_client = self._aws_handler.create_lambda_client() #boto3.client('lambda', region_name=aws_region)

    def send_error_mail(self, error_category: str, error_msg: str):
        params = {'error_category': error_category, 'error_msg': error_msg}

        response = self.lambda_client.invoke(
            FunctionName='arn:aws:lambda:...',
            InvocationType='RequestResponse',
            Payload=json.dumps(params),
        )
        return response

    def handle_error(self, error_category: str, error_msg: str):
        self.logger.error(error_category)
        self.logger.error(error_msg)
        self.send_error_mail(error_category, error_msg)


class ErrorHandlingDecorator:
    def __init__(self, error_notifier: ErrorNotifier):
        self.error_notifier = error_notifier

    def __call__(self, fn: Callable):
        def wrapped_function(*args, **kwargs):
            try:
                return fn(*args, **kwargs)
            except Exception as e:
                subject = f"ERROR OCCURRED WHILE RUNNING FUNCTION: {fn.__name__}"
                message = traceback.format_exc()
                self.error_notifier.handle_error(subject, message)
                raise e  # Reraise the exception after logging and notifying
        return wrapped_function

# The class-level decorator to apply error handling across all methods
def error_handler_class_decorator(cls):
    class WrapperClass(cls):
        def __getattribute__(self, name):
            method = super().__getattribute__(name)  # Access the original method
            if callable(method):  # Check if it's a callable (i.e., a method)
                @wraps(method)
                def wrapped_method(*args, **kwargs):
                    try:
                        return method(*args, **kwargs)
                    except Exception as e:
                        subject = f"ERROR in method: {name}"
                        message = traceback.format_exc()
                        if hasattr(self, '_error_notifier'):
                            self._error_notifier.handle_error(subject, message)
                        else:
                            raise RuntimeError("Error notifier not set up.")
                        raise e
                return wrapped_method
            return method  # Return the original attribute if it's not a method
    return WrapperClass