import socket
import sys
import threading
import json
import time
import random
import heapq
from datetime import datetime

# ===== VARIÁVEIS GERAIS =====
my_id = None
sock = None
routers = {}       # {id: {'ip': ip, 'porta': porta}}
links = {}         # {id_origem: {id_destino: custo}}
routing_table = {} # {id_destino: id_next_hop}

# Controle de Confiabilidade (Stop-and-Wait)
current_seq = 0
ack_event = threading.Event()

# ===== FUNÇÕES DE CONFIGURAÇÃO E ROTEAMENTO =====

def carregar_configuracoes():
    """Lê os arquivos de configuração de roteadores e enlaces."""
    try:
        with open('roteador.config', 'r') as f:
            for linha in f:
                partes = linha.strip().split()
                if len(partes) == 3:
                    r_id, porta, ip = int(partes[0]), int(partes[1]), partes[2]
                    routers[r_id] = {'ip': ip, 'porta': porta}
                    links[r_id] = {} # Inicializa o dicionário de enlaces para cada nó
                    
        with open('enlaces.config', 'r') as f:
            for linha in f:
                partes = linha.strip().split()
                if len(partes) == 3:
                    origem, destino, custo = int(partes[0]), int(partes[1]), int(partes[2])
                    # Grafo bidirecional
                    links[origem][destino] = custo
                    links[destino][origem] = custo
    except FileNotFoundError as e:
        print(f"Erro: Arquivo de configuração não encontrado ({e.filename}).")
        sys.exit(1)

def calcular_dijkstra():
    """Calcula as rotas mais curtas usando Dijkstra e monta a tabela de encaminhamento."""
    distancias = {r: float('inf') for r in routers}
    distancias[my_id] = 0
    pais = {r: None for r in routers}
    
    fila_prioridade = [(0, my_id)]
    
    while fila_prioridade:
        dist_atual, u = heapq.heappop(fila_prioridade)
        
        if dist_atual > distancias[u]:
            continue
            
        for v, peso in links[u].items():
            distancia_alternativa = dist_atual + peso
            if distancia_alternativa < distancias[v]:
                distancias[v] = distancia_alternativa
                pais[v] = u
                heapq.heappush(fila_prioridade, (distancia_alternativa, v))
                
    # Constrói a tabela de encaminhamento (Next Hop)
    for destino in routers:
        if destino == my_id:
            continue
        if pais[destino] is None:
            continue # Nó inalcançável
            
        # Percorre de trás pra frente até achar o vizinho direto
        atual = destino
        while pais[atual] != my_id:
            atual = pais[atual]
        routing_table[destino] = atual

# ===== LOGGING =====

def registrar_log(acao, pacote):
    """Registra a atividade no arquivo de log do nó."""
    hora = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    msg_log = f"[{hora}] {acao} | Tipo: {pacote['tipo']} | Origem: {pacote['src']} | Destino: {pacote['dst']} | Seq: {pacote['seq']}\n"
    with open(f"roteador_{my_id}.log", "a") as f:
        f.write(msg_log)

# ===== REDE E COMUNICAÇÃO =====

def enviar_udp(pacote, next_hop_id):
    """Envia o pacote via socket UDP para o próximo salto."""
    ip_dest = routers[next_hop_id]['ip']
    porta_dest = routers[next_hop_id]['porta']
    dados = json.dumps(pacote).encode('utf-8')
    sock.sendto(dados, (ip_dest, porta_dest))

def encaminhar_pacote(pacote):
    """Verifica a tabela de roteamento e envia o pacote para o próximo roteador."""
    destino_final = pacote['dst']
    
    if destino_final not in routing_table:
        print(f"Erro: Rota para o destino {destino_final} não encontrada.")
        return
        
    next_hop = routing_table[destino_final]
    enviar_udp(pacote, next_hop)

def thread_recepcao():
    """Thread dedicada a receber pacotes UDP continuamente."""
    global ack_event
    while True:
        dados, _ = sock.recvfrom(4096)
        pacote = json.loads(dados.decode('utf-8'))
        
        # 1. Simulação de Falhas: 10% de chance de descarte
        if random.random() < 0.10:
            registrar_log("Descarte", pacote)
            print(f"-> [!] Roteador {my_id} descartou aleatoriamente o pacote (Seq: {pacote['seq']}) de {pacote['src']} para {pacote['dst']}.")
            continue
            
        destino_final = pacote['dst']
        
        # 2. Se a mensagem é PARA MIM (Destino final)
        if destino_final == my_id:
            if pacote['tipo'] == 'DATA':
                registrar_log("Recebida", pacote)
                print(f"\n[MENSAGEM RECEBIDA] De: Roteador {pacote['src']} | Texto: {pacote['payload']}")
                
                # Envia ACK de confirmação de volta para a origem original
                ack_pkt = {
                    'tipo': 'ACK',
                    'seq': pacote['seq'],
                    'src': my_id,
                    'dst': pacote['src']
                }
                registrar_log("Enviada", ack_pkt)
                encaminhar_pacote(ack_pkt)
                
            elif pacote['tipo'] == 'ACK':
                registrar_log("Recebida", pacote)
                if pacote['seq'] == current_seq:
                    # Libera a thread de envio que estava aguardando
                    ack_event.set()
                    
        # 3. Se a mensagem NÃO É para mim (Devo encaminhar)
        else:
            registrar_log("Encaminhada", pacote)
            print(f"-> Roteador {my_id} encaminhando mensagem (Seq: {pacote['seq']}) para o destino {destino_final}")
            encaminhar_pacote(pacote)

def interface_usuario():
    """Interface via console para o usuário enviar mensagens (Stop-and-Wait)."""
    global current_seq, ack_event
    
    print("\n--- Sistema de Mensageria P2P Inicializado ---")
    print(f"ID Local: {my_id} | Porta: {routers[my_id]['porta']}")
    print("Tabela de Encaminhamento:", routing_table)
    print("Digite no formato: [ID_Destino] [Mensagem]")
    print("----------------------------------------------\n")
    
    while True:
        try:
            entrada = input("Enviar> ").strip().split(" ", 1)
            if len(entrada) < 2:
                print("Formato inválido. Tente: [Destino] [Mensagem]")
                continue
                
            destino_id = int(entrada[0])
            texto = entrada[1]
            
            if destino_id not in routers:
                print("ID de destino inexistente.")
                continue
                
            # Restrição de payload
            if len(texto) > 100:
                print("Aviso: Mensagem excedeu 100 caracteres. Será truncada.")
                texto = texto[:100]
                
            pacote = {
                'tipo': 'DATA',
                'seq': current_seq,
                'src': my_id,
                'dst': destino_id,
                'payload': texto
            }
            
            # Lógica do Stop-and-Wait (Tenta até o ACK chegar)
            sucesso = False
            tentativas = 1
            
            while not sucesso:
                registrar_log("Enviada", pacote)
                encaminhar_pacote(pacote)
                print(f"   [Enviando tentativa {tentativas} - Aguardando ACK...]")
                
                # Aguarda o ACK por 3 segundos
                if ack_event.wait(timeout=3.0):
                    print("   [+] Mensagem entregue com sucesso e ACK recebido!\n")
                    ack_event.clear()
                    current_seq = 1 - current_seq  # Alterna sequência entre 0 e 1
                    sucesso = True
                else:
                    print("   [-] Timeout! ACK não recebido. Reenviando...")
                    tentativas += 1
                    
        except ValueError:
            print("O ID do destino deve ser um número inteiro.")
        except Exception as e:
            print(f"Erro inesperado: {e}")

# ===== INICIALIZAÇÃO =====

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Uso: python roteador.py <ID_DO_ROTEADOR>")
        sys.exit(1)
        
    my_id = int(sys.argv[1])
    
    carregar_configuracoes()
    
    if my_id not in routers:
        print(f"Erro: ID {my_id} não encontrado no arquivo roteador.config")
        sys.exit(1)
        
    calcular_dijkstra()
    
    # Configuração do Socket UDP
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind((routers[my_id]['ip'], routers[my_id]['porta']))
    
    # Limpa/cria o arquivo de log para esta execução
    open(f"roteador_{my_id}.log", "w").close()
    
    # Inicia a thread que ouve a rede
    t_recv = threading.Thread(target=thread_recepcao, daemon=True)
    t_recv.start()
    
    # Mantém o fluxo principal na interface do usuário
    interface_usuario()