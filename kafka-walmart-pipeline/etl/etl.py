print("proceso load y transform")

import pandas as pd 
import os 
import csv 
import json
import numpy as np

datos = r"C:\Users\zabu\Desktop\walmart\data\walmart-products.csv"
limpios = r"C:\Users\zabu\Desktop\walmart\data\walmart-limpios.csv"


def transform(datos, limpios): 
    try: 
        df = pd.read_csv(datos)
        print(df.head())

        df['timestamp'] = pd.to_datetime(df['timestamp'], format='%Y-%m-%d %H:%M:%S.%f', errors='coerce')

        df['date_product'] = df['timestamp'].dt.date
        df['time_product'] = df['timestamp'].dt.time


        #df['hour_product'] = df['timestamp'].str.split(' ').str[0]
        #df['date_product'] = df['timestamp'].str.split(' ').str[1]

        df['negative_of_top_reviews'] = df['top_reviews'].str.split(' ').str[0]
        df['positive_of_top_reviews'] = df['top_reviews'].str.split(' ').str[1]

        df['final_price'] = df['final_price'].replace('*', np.nan)
        media_final_price = df['final_price'].mean()
        df['final_price'] = df['final_price'].fillna(media_final_price)

        df['initial_price'] = df['initial_price'].replace('*', np.nan)
        media_initial_price = df['initial_price'].mean()
        df['initial_price'] = df['initial_price'].fillna(media_initial_price)


        def parse_top_reviews(value, key, subkey):
            try: 
                data = json.loads(value)
                return data.get(key, {}).get(subkey)
            except Exception: 
                return np.nan
            
        df['negative_rating'] = df['top_reviews'].apply(
            lambda x: parse_top_reviews(x, 'negative', 'rating')
        )

        df['negative_review'] = df['top_reviews'].apply(
            lambda x: parse_top_reviews(x, 'negative', 'review')
        )

        df['positive_rating'] = df['top_reviews'].apply(
            lambda x: parse_top_reviews(x, 'positive', 'rating')
        )

        df['positive_review'] = df['top_reviews'].apply(
            lambda x: parse_top_reviews(x, 'positive', 'review')
        )

        df['Price_diff'] = df['initial_price'] - df['final_price']


        #vamos a validar la longitud de upc y gtin

        def validate_code(value, valid_lengths):
            if pd.isna(value): 
                return 'unknown'
            value = str(value)
            return 'valid' if len(value) in valid_lengths else 'not_valid'
        
        df['validation_upc'] = df['upc'].apply(lambda x: validate_code(x, [12]))

        df['validation_gtin'] = df['gtin'].apply(lambda x: validate_code(x, [12, 13]))
        
        #estado derivado 

        #availability_type = "delivery_only"

        #la logica es la siguiente: 

        #si en la columna delivery es true y pickup false entonces regresa un "delivery_only"
        #si en la columna delivery es false y pickup es false entonces regresa un "pickup_only"
        #si en la columna delivery es true y en pickup es igualmente true, entonces nos regresa un "delivery_and_pickup"
        #si en la columna delivery es false y en pickup igual, entonces tenemo un "Unavailable"

        #def availability_type(row):
        #    if (row['available_for_delivery'] == 'True') and (row['available_for_pickup'] == 'False'): 
        #        return 'delivery_only'
        #    elif (row['available_for_delivery'] == 'False') and (row['available_for_pickup'] == 'True'): 
        #        return 'pickup_only'
        #    elif (row['available_for_delivery'] == 'True') and (row['available_for_pickup'] == 'True'):
        ##        return 'delivery_and_pickup'
        ##    elif(row['available_for_delivery'] == 'False') and (row['available_for_pickup'] == 'False'): 
        #        return 'unavailable'
        #    else: 
        #         return 'unknown'
            
        #df['availability_type'] = df.apply(availability_type, axis=1)   
        
        def availability_type(row):
            available_for_delivery = bool(row['available_for_delivery'])
            available_for_pickup = bool(row['available_for_pickup'])

            if available_for_delivery and not available_for_pickup: 
                return 'delivery_only'
            elif not available_for_delivery and available_for_pickup:
                return 'pickup_only'
            elif available_for_delivery and available_for_pickup: 
                return 'delivery_and_pickup'
            elif not available_for_delivery and not available_for_pickup:
                return 'unavailable'
            else: 
                return 'unknown'
            
        df['availability_type'] = df.apply(availability_type, axis=1)

        #disponibilidad fisica vs digital 

        df['is_physical_store_item'] = df['aisle'].apply(
            lambda x: True if pd.notna(x) else False
        )
        #extraemos parte de free_returns

        df['number_of_free_returns'] = df['free_returns'].str.extract(r'([-+]?\d*\.?\d+)')

        df['text_of_free_returns'] = df['free_returns'].str.replace(r'[-+]?\d*\.?\d+', '', regex=True).str.strip()

        ##regresos gratis


        df['return_window_days'] = (
            df['free_returns']
            .str.extract(r'(\d+)')
            .astype(float)
        )

        df['return_policy_type'] = df['free_returns'].str.lower().apply(
            lambda x: 'free' if isinstance(x, str) and 'free' in x else 'not_free'
        )

        df['is_free_return'] = df['return_policy_type'] == 'free'

        #limpieza de produc_name

        df['product_name_clean'] = df['product_name'].str.replace(r'[-+]?\d*\.?\d+', '', regex=True).str.strip()

        df['lower_product_name_clean'] = df['product_name_clean'].str.lower()

        CL = ['red', 'black', 'green', 'yellow', 'white', 'pink', 'grey', 'blue', 'purple']

        def color_of_product_name(product_name):
            if not isinstance(product_name, str):
                return 'unknown'
            for color in CL: 
                if color in product_name: 
                    return color
            return 'unknown'
 
            
        df['color_of_product_name'] = df['lower_product_name_clean'].apply(color_of_product_name)

        MAT = ['cotton', 'polyester', 'linen', 'microfiber'] #material=MAT

        def material_of_product_name(product_name):
            if not isinstance(product_name, str):
                return 'unknown'
            for material in MAT: 
                if material in product_name: 
                    return material
            return 'unknown'

        df['material_of_product_name'] = df['lower_product_name_clean'].apply(material_of_product_name) 

        #product_type
        
        PT = ['curtain', 'duvet', 'sheet', 'blanket', 'pillow', 'wood', 'metal', 'aluminium', 'cobre']

        def product_type_of_product_name(product_name):
            if not isinstance(product_name, str):
                return 'unknown'
            for product_type in PT: 
                if product_type in product_name: 
                    return product_type
            return 'unknown'
        
        df['product_type_of_product_name'] = df['lower_product_name_clean'].apply(product_type_of_product_name)

        #porcentaje de descuento 

        df['discount_pct'] =  ( (df['initial_price'] - df['final_price'])/df['initial_price'] )

        #clasificacion de descuento

        DPCT = df['discount_pct']

        def discount_bucket(DPCT):
            if 0 <= DPCT < 10: return 'low'
            elif 10 == DPCT <30: return 'medium'
            elif DPCT >= 30: return 'high'
            else: 
                return 'none'
            
        df['discount_bucket'] = DPCT.apply(discount_bucket)

        #########
        #calidad y confiabilidad del producto 
        #########

        #reputacion de un producto
        #  
        df['review_score'] = df['positive_rating'] - df['negative_rating']
        
        RESC = df['review_score']

        def product_reputation(RESC):
            if RESC == 5: return 'excellent'
            elif RESC == 4: return 'good'
            elif RESC == 3: return 'risky'
            elif RESC == 2: return 'poor'
            else: 
                return 'unknow'
            
        df['product_reputation'] = RESC.apply(product_reputation)


        df.to_csv(limpios, index=False, encoding='utf-8')

        return True 
    except Exception as e: 
        print(f"hubo un error: {e}")
        return False 

if __name__ == "__main__":
    transform(datos, limpios)


