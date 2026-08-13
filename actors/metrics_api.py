from flask import Flask, render_template
from prometheus_client import Summary, MetricsHandler, Counter

from tapisservice.tapisflask.utils import TapisApi


from cors import add_cors
from controllers import MetricsResource, CronResource

from errors import errors

from api_errors import handle_error

app = Flask(__name__)
add_cors(app)
api = TapisApi(app, errors=errors)

REQUEST_TIME = Summary('request_processing_seconds', 'DESC: Time spent processing request')

# todo - probably should add a basic auth check
# for now, we comment this out because we do not authenticate the calls from prometheus;

# Authn/z
# @app.before_request
# def auth():
#     authn_and_authz()

api.handle_error = handle_error
api.handle_exception = handle_error
api.handle_user_exception = handle_error

# Resources
api.add_resource(MetricsResource, '/metrics')
api.add_resource(CronResource, '/cron')

if __name__ == '__main__':
    app.run(host='0.0.0.0', debug=True)

######### This is no longer used. Now using `metrics_cron_check.sh` for metrics and cron