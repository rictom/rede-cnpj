# -*- coding: utf-8 -*-

import re, unicodedata, string 

def validar_cpf(cpf):
    """
    Valida CPFs, retornando apenas a string de números válida.
    se tiver menos de 11 algarismos, preenche
    """
    cpf = ''.join(re.findall(r'\d', str(cpf)))
    
    if not cpf:
        return ''
    
    if len(cpf) > 11:
        if cpf[:len(cpf)-11]=='0'.zfill(len(cpf)-11):
            cpf = cpf[len(cpf)-11:]
        else:
            return ''
        
    if len(cpf)<3:
        return ''
    
    if len(cpf) < 11:
        cpf = cpf.zfill(11)
        
    
    numbers = [int(digit) for digit in cpf if digit.isdigit()]

    # Validação do primeiro dígito verificador:
    sum_of_products = sum(a*b for a, b in zip(numbers[0:9], range(10, 1, -1)))
    expected_digit = (sum_of_products * 10 % 11) % 10
    if numbers[9] != expected_digit:
        return ''

    # Validação do segundo dígito verificador:
    sum_of_products = sum(a*b for a, b in zip(numbers[0:10], range(11, 1, -1)))
    expected_digit = (sum_of_products * 10 % 11) % 10
    if numbers[10] != expected_digit:
        return ''

    return cpf
#.def validar_cpf(cpf):

def validar_cnpj(cnpj):
    """
    Valida CNPJs, retornando apenas a string de números válida.
    """
    
    cnpj = ''.join(re.findall(r'\d', str(cnpj)))
    
    if not cnpj:
        return ''
    cnpjin = cnpj
    if len(cnpj) > 14:
        if cnpj[:len(cnpj)-14]=='0'.zfill(len(cnpj)-14):
            cnpj = cnpj[len(cnpj)-14:]
        else:
            return ''
    if len(cnpj)<3:
        return ''
    
    if len(cnpjin)==8:
        cnpj += '000100'
    cnpj = cnpj.zfill(14)
    
    cnpj = ''.join(re.findall(r'\d', str(cnpj)))

    
    # Pega apenas os 12 primeiros dígitos do CNPJ e gera os 2 dígitos que faltam
    inteiros = list(map(int, cnpj))
    novo = inteiros[:12]
    
    prod = [5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2]
    while len(novo) < 14:
        r = sum([x*y for (x, y) in zip(novo, prod)]) % 11
        if r > 1:
            f = 11 - r
        else:
            f = 0
        novo.append(f)
        prod.insert(0, 6)
    
    # Se o número gerado coincidir com o número original, é válido
    if novo == inteiros:
        return cnpj
    if len(cnpjin)==8: #8 digitos da matriz
        return cnpj[:12]+str(novo[12])+str(novo[13])
    return ''
#.def validar_cnpj(cnpj):

def cnpj_formatado(cnpj):
    return f"{cnpj[:2]}.{cnpj[2:5]}.{cnpj[5:8]}/{cnpj[8:12]}-{cnpj[12:]}"
#.def cnpj_formatado(cnpj):

exprTerminaCPF = re.compile(r'.*\d{11}$')
def removeCPFFinal(nomeIn):
    if not nomeIn:
        return ''
    if exprTerminaCPF.search(nomeIn):
        return nomeIn[:-11].strip()
    else:
        return nomeIn
#.def removeCPFFinal

def soCaracteres(data):
    '''remove acentuacao e mantém só os caracteres'''
    if data is None:
        return ''
    t=''.join(x for x in unicodedata.normalize('NFKD', data) if x in string.printable)
    return re.sub(r'\W',' ',t)

dicAbreviaturas = {
        "A":"AREA",
        "AC":"ACESSO",
        "ACA":"ACAMPAMENTO",
        "AD":"ADRO",
        "AE":"AREA ESPECIAL",
        "AER":"AEROPORTO",
        "AL":"ALAMEDA",
        "AR":"AREA",
        "ART":"ARTERIA",
        "AT":"ALTO",
        "ATL":"ATALHO",
        "AV":"AVENIDA",
        "AVEN":"AVENIDA",
        "AVC":"AVENIDA CONTORNO",
        "BAL":"BALNEARIO",
        "BC":"BECO",
        "BEL":"BELVEDERE",
        "BL":"BLOCO",
        "BSQ":"BOSQUE",
        "BVD":"BOULEVARD",
        "BX":"BAIXA",
        #"C":"CAIS",
        "CAL":"CALCADA",
        "CAM":"CAMINHO",
        "CAN":"CANAL",
        "CH":"CHACARA",
        "CHA":"CHAPADAO",
        "CIR":"CIRCULAR",
        "CJ":"CONJUNTO",
        "CMP":"COMPLEXO VIARIO",
        "CND":"CONDOMINIO",
        "COL":"COLONIA",
        "CON":"CONDOMINIO",
        "COR":"CORREDOR",
        "CPO":"CAMPO",
        "CRG":"CORREGO",
        "DSC":"DESCIDA",
        "DSV":"DESVIO",
        "DT":"DISTRITO",
        "ENT":"ENTRADA PARTICULAR",
        "EQ":"ENTREQUADRA",
        "ESC":"ESCADA",
        "ESP":"ESPLANADA",
        "EST":"ESTRADA",
        "ETC":"ESTACAO",
        "ETD":"ESTADIO",
        "ETN":"ESTANCIA",
        "EVD":"ELEVADA",
        "FAV":"FAVELA",
        "FAZ":"FAZENDA",
        "FER":"FERROVIA",
        "FNT":"FONTE",
        "FRA":"FEIRA",
        "FTE":"FORTE",
        #"GAL":"GALERIA",
        "GJA":"GRANJA",
        "HAB":"HABITACIONAL",
        "IA":"ILHA",
        "JD":"JARDIM",
        "LAD":"LADEIRA",
        "LD":"LADEIRA",
        "LG":"LAGO",
        "LGA":"LAGO",
        "LGO":"LARGO",
        "LOT":"LOTEAMENTO",
        "LRG":"LARGO",
        "MNA":"MARINA",
        "MOD":"MODULO",
        "MRO":"MORRO",
        "MTE":"MONTE",
        "NUC":"NUCLEO",
        "OTR":"OUTROS",
        "PAR":"PARALELA",
        "PAS":"PASSARELA",
        "PAT":"PATIO",
        "PC":"PRACA",
        "PCA":"PRACA",
        "PDA":"PARADA",
        "PDO":"PARADOURO",
        "PNT":"PONTA",
        "PQ":"PARQUE",
        "PR":"PRAIA",
        "PRL":"PROLONGAMENTO",
        "PRQ":"PARQUE",
        "PSA":"PASSARELA",
        "PSG":"PASSAGEM",
        "PTE":"PONTE",
        "PTO":"PATIO",
        "Q":"QUADRA",
        "QD":"QUADRA",
        "QTA":"QUINTAS",
        "R":"RUA",
        "RAM":"RAMAL",
        "RDV":"RODOVIA",
        "REC":"RECANTO",
        "RER":"RETIRO",
        "RES":"RESIDENCIAL",
        "RET":"RETA",
        "RMP":"RAMPA",
        "ROD":"RODOVIA",
        "ROT":"ROTULA",
        "RTN":"RETORNO",
        "RTT":"ROTATORIA",
        "SIT":"SITIO",
        "SRV":"SERVIDAO",
        "ST":"SETOR",
        "SUB":"SUBIDA",
        "TCH":"TRINCHEIRA",
        "TER":"TERMINAL",
        "TR":"TRAVESSA",
        "TRV":"TREVO",
        "TV":"TRAVESSA",
        "UNI":"UNIDADE",
        "V":"VIA",
        "VAL":"VALE",
        "VD":"VIADUTO",
        "VER":"VEREDA",
        "VEV":"VIELA",
        "VEX":"VIAEXPRESSA",
        "VIA":"VIA",
        "VL":"VILA",
        "VLA":"VIELA",
        "VLE":"VALE",
        "VRT":"VARIANTE",
        #termos que não estão na tabela logradouro cnpj
        "ALM":"ALMIRANTE",
        "AND":"ANDAR",
        "AP":"APARTAMENTO",
        "APART":"APARTAMENTO",
        "APT":"APARTAMENTO",
        "APTO":"APARTAMENTO",
        "BL":"BLOCO",
        "BRIG":"BRIGADEIRO",
        "CAP":"CAPITAO",
        "CASA":"",
        "CS":"",
        "CEL":"CORONEL",
        "CMTE":"COMANDANTE",
        #"CON":"CONEGO",
        "CONJ":"CONJUNTO",
        "DA":"",
        "DAS":"",
        "DE":"",
        "DEP":"DEPUTADO",
        "DO":"",
        "DOS":"",
        "DR":"DOUTOR",
        "ED":"EDIFICIO",
        "EDF":"EDIFICIO",
        "ENG":"ENGENHEIRO",
        "ETR":"ESTRADA",
        "FDS":"FUNDOS",
        "FR":"FREI",
        "GAL":"GENERAL",
        "GEN":"GENERAL",
        "GLEB":"GLEBA",
        "LIN":"LINHA",
        "LINH":"LINHA",
        "LJ":"LOJA",
        "LT":"LOTE",
        "MAL":"MARECHAL",
        "MIN":"MINISTRO",
        "MJ":"MAJOR",
        "MONS":"MONSENHOR",
        #"OTR":"",
        "OTRS":"",
        "OUTROS":"",
        "PAS":"PASSARELA",
        "PE":"PADRE",
        "POV":"POVOADO",
        "PRAC":"PRACA",
        "PRC":"PRACA",
        "PRES":"PRESIDENTE",
        "PROF":"PROFESSOR",
        "PROFA":"PROFESSORA",
        "PTO":"PATIO",
        #"QD":"QUADRA",
        "QDA":"QUADRA",
        "QDRA":"QUADRA",
        "SARG":"SARGENTO",
        "SEN":"SENADOR",
        "SL":"SALA",
        "SN":"",
        "STA":"SANTA",
        "STO":"SANTO",
        "TEN":"TENENTE",
    }

sAbreviaturasExtenso = {v for k,v in dicAbreviaturas.items() if v}
sAbreviaturas = {k for k,v in dicAbreviaturas.items() if v}
sTermosARemover = {k for k,v in dicAbreviaturas.items() if not v}
regex1 = re.compile(r'([0-9]+)[.]([0-9]+)')
regex2 = re.compile(r'([A-Z])(\d)')
regex3 = re.compile(r'(\d)([A-Z])')
tremovenumerosespacos = str.maketrans(string.ascii_letters,string.ascii_letters,string.digits+' ')

def normalizaEndereco(enderecoIn, ignoraEnderecoSoComNumeros = True, ignoraEnderecoSemNumeros = True, bremoveTodasAbreviaturas=False):
    '''ajusta endereco, removendo ponto de números, removendo s/n, expandindo siglas comuns
       como R, AV. No final, ordena o resultado
       usar bremoveLogradouroInicial=True quando normalizar um endereço para buscar na base. Quando se criar a tabela, usar bremoveLogradouroInicial=False
       
       '''
    #junta números com ponto, por exemplo, 3.222 fica 3222
    if 1:
        enderecoAux = re.sub(r'([0-9]+)[.]([0-9]+)', '\\1\\2', enderecoIn).upper() #remove ponto de número
        enderecoAux = re.sub(r'([A-Z])(\d)', '\\1 \\2', enderecoAux) #separa letra de dígito
        enderecoAux = re.sub(r'(\d)([A-Z])', '\\1 \\2', enderecoAux) #separa digito de letra
    else: #fazendo compile fica mais lento!
        enderecoAux = regex1.sub(r'\\1\\2', enderecoIn).upper() #remove ponto de número
        enderecoAux = regex2.sub(r'\\1 \\2', enderecoAux) #separa letra de dígito
        enderecoAux = regex3.sub(r'\\1 \\2', enderecoAux) #separa digito de letra        
    
    #enderecoAux = ' ' + enderecoAux.upper() + ' '
    enderecoAux = " %s " %(soCaracteres(enderecoAux))
    enderecoAux = enderecoAux.replace(' S N ',' ').strip()
    # remove zeros e zeros à esquerda
    #enderecoAux = re.sub(' 0+([^ ]*) ', ' \\1 ', enderecoAux)
    if not enderecoAux:
        return ''
    lendereco = enderecoAux.split()
    if len(lendereco)==0:
        return ''
    #if lendereco[0]=='R': lendereco[0]='RUA'
    #elif lendereco[0]=='Q': lendereco[0]='QUADRA'
    if lendereco[0]=='LOC':
        lendereco[0]=''
    # remove palavras duplicadas
    palavras = set()
    #letras = set()
    numeros = []
    #tremovenumerosespacos = str.maketrans(string.ascii_letters,string.ascii_letters,string.digits+' ')
    for k,pedaco in enumerate(lendereco):
        #if k==0 and pedaco in sAbreviaturasExtenso:        
        if bremoveTodasAbreviaturas or k==0:
            if (pedaco in sAbreviaturasExtenso) or (pedaco in sAbreviaturas):
                continue
        # if k==0 and (pedaco in sAbreviaturasExtenso or pedaco in sAbreviaturas):
        #     continue
        pedacoAjustado = pedaco
        # #not bremoveLogradouroInicial: #removido, supoe que entrada não tenha abreviaturas (fica diferente da versão para normalizar endereço para criar tabela)
        if pedaco in dicAbreviaturas:
            if len(pedaco)>1 or k<=1: #alguns casos como R ou Q só se for no começo do nome
                pedacoAjustado = dicAbreviaturas[pedaco]
        if pedaco in sTermosARemover:
            continue                
                    
        if pedacoAjustado: # !='':
            if pedacoAjustado.isdigit():
                #pedacoAjustado = re.sub('0+([^ ]*)', '\\1', pedacoAjustado) #remove zero à esquerda (dá erro)
                pedacoAjustado = pedacoAjustado.lstrip('0') #remove zero à esquerda
                if pedacoAjustado: # != '':
                    numeros.append(pedacoAjustado)
            else:
                palavras.add(pedacoAjustado)
    palavrasOrdenadas = sorted(list(palavras)) #<---------------------Ordenação, pode ser removido
    if ignoraEnderecoSemNumeros: #há muitos endereços sem número
        if not numeros:
            return ''
    if ignoraEnderecoSoComNumeros and not palavrasOrdenadas:
        return ''
    palavrasOrdenadas.extend(numeros)
    endereco = ' '.join(palavrasOrdenadas)
    return endereco
    if ignoraEnderecoSoComNumeros:
        if endereco.translate(tremovenumerosespacos) == '': #remove numeros e espaço
        #if endereco.replace(' ','').isdigit():
            return ''
        else:
            return endereco
    else:
        return endereco
#.def NormalizaEndereco