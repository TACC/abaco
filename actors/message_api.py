from flask import Flask

from tapisservice.tapisflask.utils import TapisApi


from cors import add_cors
from auth import authn_and_authz
from controllers import MessagesResource

from api_errors import handle_error

app = Flask(__name__)
add_cors(app)
api = TapisApi(app)

# Authn/z
@app.before_request
def auth():
    authn_and_authz()

# set up error handling
api.handle_error = handle_error
api.handle_exception = handle_error
api.handle_user_exception = handle_error

# Resources
api.add_resource(MessagesResource, '/actors/<string:actor_id>/messages')

if __name__ == '__main__':
    app.run(host='0.0.0.0', debug=True)
