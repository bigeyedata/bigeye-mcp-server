"""
Authentication module for Bigeye MCP Server

Provides authentication management.
"""

import os
import json
from typing import Optional, Dict, Any, List
from datetime import datetime, timedelta


class BigeyeAuthClient:
    """Enhanced Bigeye client with authentication management"""
    
    def __init__(self, session=None):
        self.current_instance = None
        self.current_workspace_id = None
        self.api_key = None
        self.session = session
        self._workspaces_cache = {}
        self._cache_expiry = {}
    
    @property
    def is_authenticated(self) -> bool:
        """Check if client is authenticated"""
        return bool(self.api_key and self.current_instance and self.current_workspace_id)
    
    @property
    def api_base_url(self) -> Optional[str]:
        """Get API base URL"""
        if not self.current_instance:
            return None
        return f"{self.current_instance}/api/v1"
    
    async def test_authentication(self, instance: str, api_key: str) -> Dict[str, Any]:
        """Test if API key is valid"""
        if not self.session:
            import httpx
            async with httpx.AsyncClient() as client:
                return await self._test_auth_with_client(client, instance, api_key)
        else:
            return await self._test_auth_with_client(self.session, instance, api_key)
    
    async def _test_auth_with_client(self, client, instance: str, api_key: str) -> Dict[str, Any]:
        """Internal method to test auth with a given client"""
        headers = {
            'Authorization': f'apikey {api_key}',
            'Content-Type': 'application/json'
        }
        
        try:
            # First try the user endpoint
            response = await client.get(
                f"{instance}/api/v1/user",
                headers=headers,
                follow_redirects=False
            )
            
            if response.status_code == 200:
                try:
                    user_data = response.json()
                    # Handle case where response might be a string or invalid JSON
                    if isinstance(user_data, str):
                        return {
                            'valid': False,
                            'error': f'Invalid response format: {user_data[:100]}'
                        }
                    return {
                        'valid': True,
                        'user': user_data.get('email', 'Unknown'),
                        'instance': instance
                    }
                except Exception as e:
                    return {
                        'valid': False,
                        'error': f'Failed to parse response: {str(e)}'
                    }
            elif response.status_code == 404:
                # If user endpoint doesn't exist, try workspaces endpoint
                # This is a fallback for instances that don't have /api/v1/user
                response = await client.get(
                    f"{instance}/api/v1/workspaces",
                    headers=headers,
                    follow_redirects=False
                )
                
                if response.status_code == 200:
                    # If we can list workspaces, auth is valid
                    try:
                        # Verify response is valid JSON
                        workspaces = response.json()
                        if isinstance(workspaces, str):
                            return {
                                'valid': False,
                                'error': f'Invalid workspaces response format: {workspaces[:100]}'
                            }
                        return {
                            'valid': True,
                            'user': 'Authenticated User',  # Can't get email without user endpoint
                            'instance': instance
                        }
                    except Exception as e:
                        return {
                            'valid': False,
                            'error': f'Failed to parse workspaces response: {str(e)}'
                        }
                else:
                    return {
                        'valid': False,
                        'error': f'Authentication failed: {response.status_code}'
                    }
            else:
                return {
                    'valid': False,
                    'error': f'Authentication failed: {response.status_code}'
                }
        except Exception as e:
            import traceback
            print(f"[BIGEYE AUTH DEBUG] Connection error: {str(e)}")
            print(f"[BIGEYE AUTH DEBUG] Traceback: {traceback.format_exc()}")
            return {
                'valid': False,
                'error': f'Connection error: {str(e)}'
            }
    
    async def discover_workspaces(self, instance: str, api_key: str) -> List[Dict[str, Any]]:
        """Discover available workspaces"""
        # Check cache first
        cache_key = f"{instance}:{api_key[:8]}"
        if cache_key in self._workspaces_cache:
            if datetime.now() < self._cache_expiry.get(cache_key, datetime.min):
                return self._workspaces_cache[cache_key]
        
        if not self.session:
            import httpx
            async with httpx.AsyncClient() as client:
                workspaces = await self._discover_workspaces_with_client(client, instance, api_key)
        else:
            workspaces = await self._discover_workspaces_with_client(self.session, instance, api_key)
        
        # Cache for 5 minutes
        self._workspaces_cache[cache_key] = workspaces
        self._cache_expiry[cache_key] = datetime.now() + timedelta(minutes=5)
        return workspaces
    
    async def _discover_workspaces_with_client(self, client, instance: str, api_key: str) -> List[Dict[str, Any]]:
        """Internal method to discover workspaces with a given client"""
        headers = {
            'Authorization': f'apikey {api_key}',
            'Content-Type': 'application/json'
        }
        
        try:
            response = await client.get(
                f"{instance}/api/v1/workspaces",
                headers=headers
            )
            if response.status_code == 200:
                try:
                    data = response.json()
                    # Handle both formats: direct list or {"workspaces": [...]}
                    if isinstance(data, dict) and 'workspaces' in data:
                        workspaces = data['workspaces']
                    elif isinstance(data, list):
                        workspaces = data
                    else:
                        print(f"[BIGEYE AUTH DEBUG] Unexpected response format: {type(data)}")
                        return []
                    return workspaces
                except Exception as e:
                    print(f"[BIGEYE AUTH DEBUG] Failed to parse workspaces: {str(e)}")
                    return []
            else:
                print(f"[BIGEYE AUTH DEBUG] Failed to get workspaces: {response.status_code}")
                return []
        except:
            return []
    
    def set_credentials(self, instance: str, workspace_id: int, api_key: str):
        """Set current credentials"""
        self.current_instance = instance.rstrip('/')
        self.current_workspace_id = workspace_id
        self.api_key = api_key
    
    def get_headers(self) -> Dict[str, str]:
        """Get headers for API requests"""
        if not self.api_key:
            return {}
        return {
            'Authorization': f'apikey {self.api_key}',
            'Content-Type': 'application/json'
        }