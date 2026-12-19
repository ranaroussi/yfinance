import json


class NestedConfig:
    def __init__(self, name, data):
        self.__dict__['name'] = name
        self.__dict__['data'] = data

    def __getattr__(self, key):
        return self.data.get(key)

    def __setattr__(self, key, value):
        self.data[key] = value

    def __len__(self):
        return len(self.__dict__['data'])

    def __repr__(self):
        return json.dumps(self.data, indent=4)


class ConfigMgr:
    def __init__(self):
        self.options = {
            'network': {'proxy': None, 'retries': 0},
            'debug': {'hide_exceptions': True, 'logging': False},
            # BCP-47 language tag and ISO 3166-1 alpha-2 country code.
            'locale': {'lang': 'en-US', 'region': 'US'},
        }

    def __getattr__(self, key):
        if key not in self.options:
            self.options[key] = {}
        return NestedConfig(key, self.options[key])

    def __contains__(self, key):
        return key in self.options

    def __repr__(self):
        return json.dumps(self.options, indent=4)

YfConfig = ConfigMgr()
