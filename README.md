# Koishi Bridge

The fair and benevolent bridge project. Her jealousy was Parsee's weakness, but Koishi is the fair and benevolent princess here to make everything right. 

In all seriousness, Koishi is a Matrix room <-> XMPP MUC bridge, picking up where [Parsee Bridge](https://foundry.fsky.io/kappachat/Parsee) left off, more ambitious in terms of features, 
less [NIH syndrome](https://www.joelonsoftware.com/2001/10/14/in-defense-of-not-invented-here-syndrome/). 

### Support Room:

**XMPP:** [koishi@group.pain.agency](xmpp:koishi@group.pain.agency?join)

**Matrix:** [#koishi:4d2.org](https://matrix.to/#/#koishi:4d2.org)

### Tip me:

[pain.agency/tip](https://pain.agency/tip)

### This project is in very early development, you likely can get it working, however expect things to be broken or missing, and rough edges!!

This project is 100% Python, I'm not a huge fan of it, but for the most part its the greatest common denominator between these platforms. Also I'd rather a bridge that exists now, someone else can make a more performant one later.

Codebase note: I've tried to separate each general area of the program to a different file, I.e. Matrix gets one file, XMPP gets one file, webserver gets a file, DB gets a file, etc. For the most part anything that is a prerequisite
to a section of code will be above the code (in terms of like functions and whatnot)

Licensed under AGPLv3

----
## Setup

### Configuration

Create a file login.json that looks like this. 
```json
{
    "vanity_name": "Koishi Bridge",
    "matrix": {
        "domain": "https://matrix.4d2.org",
        "mxid": "@koishi-jjj333_p:4d2.org",
        "password": "[redacted]"
    },
    "xmpp": {
        "jid": "koishi.pain.agency",
        "secret": "[redacted]",
        "domain": "localhost",
        "port": 5347
    },
    "bridge-mapping": [
        {
            "xmpp": "chaos@group.pain.agency",
            "matrix": "!odwJFwanVTgIblSUtg:matrix.org"
        },
        ...
    ],
    "http_domain": "koishi.pain.agency",
    "postgresql_conn": "postgresql://koishi:[password]@localhost:[port]/koishi",
}
```
### Python virtual environment setup (recommended)

#### Instalation
1. Create a postgresql database following the schema at the top of [db.py](./db.py).
2. create a remote component in your XMPP server and a standard Matrix account for use.
3. Procure the codebase somehow.
    - for the latest and freshest code, `git clone https://github.com/jjj333-p/koishi.git`
    - for more stable code, get the latest codebase zip from [releases](https://github.com/jjj333-p/koishi/releases).
4. Create `login.json` following the above configuration.
5. Create a python virtual environment `python -m venv .venv`.
6. Activate the python environment in your shell.
    - Bash: `source /home/joseph/koishi/.venv/bin/activate`
    - Fish: `source /home/joseph/koishi/.venv/bin/activate.fish`
7. Install dependencies `pip install -r requirements.txt`

#### Running the Bridge
1. Activate the python environment in your shell
    - Bash: `source /home/joseph/koishi/.venv/bin/activate`
    - Fish: `source /home/joseph/koishi/.venv/bin/activate.fish`
2. Run the bridge `python3 main.py`
    - Since the bridge is in early development logs are quite spammy, but can contain important debug information, I recommend running it with `python3 main.py &> log.txt`

### Running with Docker

An alternative way to run this project without having to install python or all the dependencies is Docker.
 Install docker here: https://docs.docker.com/get-docker/

CREATE YOUR CONFIG:

Koishi reads its settings from a file called `login.json` in the project folder (see the Configuration section above for what goes in it). Create it before you continue.

`login.json` holds passwords, so it is deliberately not copied into the Docker image (see `.dockerignore`). You give it to the container when you start it,(check HOW TO RUN below)

Use your Postgres and XMPP servers' real hostnames or IPs in login.json. Inside a container, localhost means the container itself, so it can't reach services on your host machine.

BUILD THE IMAGE:

use the command 

```
docker build -t koishi .
 
```
  

This step is not needed every time you want to run a container. only needed again if any changes are made to the Dockerfile or to the code files but docker will make sure to use cache where no changes are made.


HOW TO RUN:

use the command

``` 
docker run --rm -p 4567:4567 -v "$(pwd)/login.json:/app/login.json:ro" koishi 

```

This will create a running container of the image you just created. 
- the "4567:4567" is mapping the host's port 4567 to the container's port 4567.

----

## Currently Supported Features:

- XMPP Puppeting (slixmpp component)
- Matrix "puppeting" via proposed [msc4144](https://github.com/beeper/matrix-spec-proposals/blob/per-message-profile/proposals/4144-per-message-profile.md)
- Bridging of messages
    - formatting conversion between XEP-0393: Message Styling and Matrix HTML styling (TODO: update screenshots?)
    - persistent id storage for reply bridging
    - media
        - fake Auth Media + redirect to original url for XMPP -> Matrix bridging
        - download and re-serve Matrix media to a url for XMPP
    - read receipt on Matrix side to confirm delivery to XMPP
    - read receipt bridging from Matrix to XMPP
- Corrections/edits
    - XMPP -> Matrix replies resolve if its a correction and reply to the original event
- automatic voicing of puppets
- bridging of moderations (XMPP), Retractions (XMPP), and Redactions (Matrix)
    - TODO: ensure server support
- bridging of kicks and bans of XMPP puppets to the Matrix side
- configuration of bridging multiple rooms (TODO: document)
    - Automatic reconnection to MUCs on disconnect
<img width="1037" height="549" alt="image" src="https://github.com/user-attachments/assets/c2ec3da6-48bf-46aa-b3b1-fa33e94ff272" />
<img width="1091" height="521" alt="image" src="https://github.com/user-attachments/assets/ebf82ec6-6644-457f-9148-c2cac930501e" />
<img width="1302" height="926" alt="image" src="https://github.com/user-attachments/assets/691c4b52-1af1-44a2-8b6d-fb115e088404" />
<img width="1043" height="97" alt="image" src="https://github.com/user-attachments/assets/e223dd39-11f7-40d3-8bee-f389151834aa" />
<img width="1056" height="89" alt="image" src="https://github.com/user-attachments/assets/f03dc8de-e8b3-4cb7-8247-87fff55c2b6c" />

## TODO:
Ranked by priority, marked by percieved difficulty if you wanted to PR

- automatically disambiguate puppets if theres duplicate nicks on Matrix side (low-med)
- bridge leaves from Matrix to XMPP (lowish)
- Bridge Bans (medium)
- Bridge Reactions (difficult, requires storing in db due to different formats)
    - Matrix is 1 reaction per event while XMPP is last reaction event contains the list of your current reactions
- When bridging message deletions, ensure server support
- Add puppeting on Matrix side (VERY HIGH)
    - bridge read receipts XMPP -> Matrix
    - use puppet to let Matrix auth verify retractions
    - maunium-appservice is undocumented and basically abandonware, we'll have to implement the appservice api manually
- bridge pfps
    - Matrix -> XMPP hard as slixmpp only has nice handling for clients not servers/components
        - maybe base on [Jabbagram](https://github.com/ventureoo/jabagram/commit/5829a5525eea891d03a6b16843a387b055eaf44f)
    - XMPP -> Matrix mainly tedious and long
- Configurability of rooms through the bot for public instances (high, perhaps not worth it)

---- 

## Contributors 

- [jjj333_p](https://pain.agency) (obviously)
- [qwertydotplus](https://qwertydotplus.cc/)
